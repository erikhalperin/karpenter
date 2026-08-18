/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package disruption

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
)

type ValidationError struct {
	error
}

func NewValidationError(err error) *ValidationError {
	return &ValidationError{error: err}
}

func IsValidationError(err error) bool {
	if err == nil {
		return false
	}
	var validationError *ValidationError
	return errors.As(err, &validationError)
}

type Validator interface {
	Validate(context.Context, Command, time.Duration) (Command, error)
}

// Validation is used to perform validation on a consolidation command.  It makes an assumption that when re-used, all
// of the commands passed to IsValid were constructed based off of the same consolidation state.  This allows it to
// skip the validation TTL for all but the first command.
type validation struct {
	clock         clock.Clock
	cluster       *state.Cluster
	kubeClient    client.Client
	cloudProvider cloudprovider.CloudProvider
	provisioner   *provisioning.Provisioner
	recorder      events.Recorder
	queue         *Queue
	reason        v1.DisruptionReason
}

type EmptinessValidator struct {
	validation
	filter         CandidateFilter
	validationType string
}

func NewEmptinessValidator(c consolidation) *EmptinessValidator {
	e := &Emptiness{consolidation: c}
	return &EmptinessValidator{
		validation: validation{
			clock:         c.clock,
			cluster:       c.cluster,
			kubeClient:    c.kubeClient,
			provisioner:   c.provisioner,
			cloudProvider: c.cloudProvider,
			recorder:      c.recorder,
			queue:         c.queue,
			reason:        v1.DisruptionReasonEmpty,
		},
		filter:         e.ShouldDisrupt,
		validationType: e.ConsolidationType(),
	}
}

func (e *EmptinessValidator) Validate(ctx context.Context, cmd Command, _ time.Duration) (Command, error) {
	validatedCandidates, err := e.validateCandidates(ctx, cmd.Candidates...)
	if err != nil {
		return Command{}, err
	}
	cmd.Candidates = validatedCandidates
	return cmd, nil
}

type ConsolidationValidator struct {
	validation
	filter         CandidateFilter
	validationType string
}

func NewSingleConsolidationValidator(c consolidation) *ConsolidationValidator {
	s := &SingleNodeConsolidation{consolidation: c}
	return &ConsolidationValidator{
		validation: validation{
			clock:         c.clock,
			cluster:       c.cluster,
			kubeClient:    c.kubeClient,
			provisioner:   c.provisioner,
			cloudProvider: c.cloudProvider,
			recorder:      c.recorder,
			queue:         c.queue,
			reason:        v1.DisruptionReasonUnderutilized,
		},
		filter:         s.ShouldDisrupt,
		validationType: s.ConsolidationType(),
	}
}

func NewMultiConsolidationValidator(c consolidation) *ConsolidationValidator {
	m := &MultiNodeConsolidation{consolidation: c}
	return &ConsolidationValidator{
		validation: validation{
			clock:         c.clock,
			cluster:       c.cluster,
			kubeClient:    c.kubeClient,
			provisioner:   c.provisioner,
			cloudProvider: c.cloudProvider,
			recorder:      c.recorder,
			queue:         c.queue,
			reason:        v1.DisruptionReasonUnderutilized,
		},
		filter:         m.ShouldDisrupt,
		validationType: m.ConsolidationType(),
	}
}

func (c *ConsolidationValidator) Validate(ctx context.Context, cmd Command, validationPeriod time.Duration) (Command, error) {
	// TODO: see if this check can be removed, as written, consolidation tests begin hanging with its removal
	if validationPeriod > 0 {
		select {
		case <-ctx.Done():
			return Command{}, errors.New("context canceled")
		case <-c.clock.After(validationPeriod):
		}
	}

	isMultiNodeDelete := len(cmd.Candidates) > 1 && cmd.Decision() == DeleteDecision

	validatedCandidates, err := c.refreshAndFilterCandidates(ctx, cmd.Candidates...)
	if err != nil {
		return Command{}, err
	}
	partialValidation := false
	if len(validatedCandidates) != len(cmd.Candidates) {
		// Only multi-node delete commands are allowed partial validations
		if !isMultiNodeDelete || len(validatedCandidates) < 2 {
			return Command{}, NewValidationError(fmt.Errorf("%d candidates are no longer valid", len(cmd.Candidates)-len(validatedCandidates)))
		}
		log.FromContext(ctx).Info(fmt.Sprintf("partial validation: %d of %d multi-node delete candidates still valid", len(validatedCandidates), len(cmd.Candidates)))
		cmd.Candidates = validatedCandidates
		partialValidation = true
	}

	// Resimulate disruption with the validated candidates
	results, err := c.validateCommand(ctx, cmd, validatedCandidates)
	if err != nil {
		return Command{}, err
	}
	// Assign the results from the validation because if we filtered/partial validated candidates
	// from above, the results will be old
	if partialValidation {
		cmd.Results = results
	}

	// Revalidate candidates after validating the command. This mitigates the chance of a race condition outlined in
	// the following GitHub issue: https://github.com/kubernetes-sigs/karpenter/issues/1167.
	revalidatedCandidates, err := c.refreshAndFilterCandidates(ctx, validatedCandidates...)
	if err != nil {
		return Command{}, err
	}
	if len(revalidatedCandidates) != len(validatedCandidates) {
		if !isMultiNodeDelete || len(revalidatedCandidates) < 2 {
			return Command{}, NewValidationError(fmt.Errorf("%d candidates are no longer valid after revalidation", len(validatedCandidates)-len(revalidatedCandidates)))
		}
		// We don't resimulate again, as it would be less valuable because the validation simulation took much less time than the original decision simulation(s)
		log.FromContext(ctx).Info(fmt.Sprintf("partial revalidation: %d of %d multi-node delete candidates still valid", len(revalidatedCandidates), len(validatedCandidates)))
		cmd.Candidates = revalidatedCandidates
	}

	return cmd, nil
}

func (e *EmptinessValidator) validateCandidates(ctx context.Context, candidates ...*Candidate) ([]*Candidate, error) {
	// This GetCandidates call filters out nodes that were nominated
	validatedCandidates, err := GetCandidates(ctx, e.cluster, e.kubeClient, e.recorder, e.clock, e.cloudProvider, e.filter, GracefulDisruptionClass, e.queue)
	if err != nil {
		return nil, fmt.Errorf("constructing validation candidates, %w", err)
	}
	validatedCandidates = mapCandidates(candidates, validatedCandidates)
	if len(validatedCandidates) == 0 {
		FailedValidationsTotal.Add(float64(len(candidates)), map[string]string{ConsolidationTypeLabel: e.validationType})
		return nil, NewValidationError(fmt.Errorf("%d candidates are no longer valid", len(candidates)))
	}
	disruptionBudgetMapping, err := BuildDisruptionBudgetMapping(ctx, e.cluster, e.clock, e.kubeClient, e.cloudProvider, e.recorder, e.reason)
	if err != nil {
		return nil, fmt.Errorf("building disruption budgets, %w", err)
	}

	if valid := lo.Filter(validatedCandidates, func(cn *Candidate, _ int) bool {
		if e.cluster.IsNodeNominated(cn.ProviderID()) {
			FailedValidationsTotal.Inc(map[string]string{ConsolidationTypeLabel: e.validationType})
			return false
		}
		if disruptionBudgetMapping[cn.NodePool.Name] == 0 {
			FailedValidationsTotal.Inc(map[string]string{ConsolidationTypeLabel: e.validationType})
			return false
		}
		disruptionBudgetMapping[cn.NodePool.Name]--
		return true
	}); len(valid) > 0 {
		return valid, nil
	}
	return nil, NewValidationError(fmt.Errorf("%d candidates failed validation because it they were nominated for a pod or would violate disruption budgets", len(candidates)))
}

// refreshAndFilterCandidates returns the subset of candidates that are still valid with fresh state, (e.g. new pods), which is necessary because pods may
// have changed if simulations took a few minutes. It then filters out candidates that are no longer disruptable, were nominated, or would violate node disruption budgets.
func (c *ConsolidationValidator) refreshAndFilterCandidates(ctx context.Context, candidates ...*Candidate) ([]*Candidate, error) {
	// GracefulDisruptionClass is hardcoded here because ValidateCandidates is only used for consolidation disruption. All consolidation disruption is graceful disruption.
	allCandidates, err := GetCandidates(ctx, c.cluster, c.kubeClient, c.recorder, c.clock, c.cloudProvider, c.filter, GracefulDisruptionClass, c.queue)
	if err != nil {
		return nil, fmt.Errorf("constructing validation candidates, %w", err)
	}
	// Of the original candidates, find refreshed candidate nodes that still exist and still pass filters (e.g. have pods that can be disrupted)
	refreshedValidCandidates := mapCandidates(candidates, allCandidates)
	if len(refreshedValidCandidates) != len(candidates) {
		FailedValidationsTotal.Add(float64(len(candidates)-len(refreshedValidCandidates)), map[string]string{ConsolidationTypeLabel: c.validationType})
	}
	if len(refreshedValidCandidates) == 0 {
		return nil, nil
	}

	// Reorder candidates to preserve the original priority ordering
	refreshedByName := map[string]*Candidate{}
	for _, fc := range refreshedValidCandidates {
		refreshedByName[fc.Name()] = fc
	}
	var ordered []*Candidate
	for _, c := range candidates {
		if fc, ok := refreshedByName[c.Name()]; ok {
			ordered = append(ordered, fc)
		}
	}

	disruptionBudgetMapping, err := BuildDisruptionBudgetMapping(ctx, c.cluster, c.clock, c.kubeClient, c.cloudProvider, c.recorder, c.reason)
	if err != nil {
		return nil, fmt.Errorf("building disruption budgets, %w", err)
	}

	// Remove candidates that 1) are nominated to have a pod scheduled on it or 2) would violdate the disruption budget
	var valid []*Candidate
	for _, vc := range ordered {
		if c.cluster.IsNodeNominated(vc.ProviderID()) {
			FailedValidationsTotal.Inc(map[string]string{ConsolidationTypeLabel: c.validationType})
			continue
		}
		if disruptionBudgetMapping[vc.NodePool.Name] == 0 {
			FailedValidationsTotal.Inc(map[string]string{ConsolidationTypeLabel: c.validationType})
			continue
		}
		disruptionBudgetMapping[vc.NodePool.Name]--
		valid = append(valid, vc)
	}
	return valid, nil
}

// validateCommand re-simulates scheduling for the given candidates and validates that the result
// is consistent with the original command's decision. Returns the fresh simulation results on success.
func (v *validation) validateCommand(ctx context.Context, cmd Command, candidates []*Candidate) (pscheduling.Results, error) {
	// None of the chosen candidate are valid for execution, so retry
	if len(candidates) == 0 {
		return pscheduling.Results{}, NewValidationError(fmt.Errorf("no candidates"))
	}
	results, err := SimulateScheduling(ctx, v.kubeClient, v.cluster, v.provisioner, nil, cmd.Nodepools, candidates...)
	if err != nil {
		return pscheduling.Results{}, fmt.Errorf("simluating scheduling, %w", err)
	}
	if !results.AllNonPendingPodsScheduled() {
		return pscheduling.Results{}, NewValidationError(errors.New(results.NonPendingPodSchedulingErrors()))
	}

	// Simulations include placement of pending pods, which presents a problem when using nodepool groups, because
	// we may not know which group a pending pod belongs too until it's placed. Therefore, we still simulate
	// all pending pods, but we exclude any newly created nodes from the result if those nodes don't belong to the
	// given nodepool group(s)
	if len(cmd.Nodepools) > 0 {
		displacedPodUIDs := sets.New[types.UID]()
		for _, c := range candidates {
			for _, p := range c.reschedulablePods {
				displacedPodUIDs.Insert(p.UID)
			}
		}
		results.NewNodeClaims = lo.Filter(results.NewNodeClaims, func(nc *pscheduling.NodeClaim, _ int) bool {
			return lo.SomeBy(nc.Pods, func(p *corev1.Pod) bool {
				return displacedPodUIDs.Has(p.UID)
			})
		})
		for _, node := range results.ExistingNodes {
			node.Pods = lo.Filter(node.Pods, func(p *corev1.Pod, _ int) bool {
				return displacedPodUIDs.Has(p.UID)
			})
		}
	}

	// We want to ensure that the re-simulated scheduling using the current cluster state produces the same result.
	// There are three possible options for the number of new candidates that we need to handle:
	// len(NewNodeClaims) == 0, as long as we weren't expecting a new node, this is valid
	// len(NewNodeClaims) > 1, something in the cluster changed so that the candidates we were going to delete can no longer
	//                    be deleted without producing more than one node
	// len(NewNodeClaims) == 1, as long as the noe looks like what we were expecting, this is valid
	if len(results.NewNodeClaims) == 0 {
		if len(cmd.Replacements) == 0 {
			// scheduling produced zero new NodeClaims and we weren't expecting any, so this is valid.
			return results, nil
		}
		// if it produced no new NodeClaims, but we were expecting one we should re-simulate as there is likely a better
		// consolidation option now
		return pscheduling.Results{}, NewValidationError(fmt.Errorf("scheduling simulation produced new results"))
	}

	// we need more than one replacement node which is never valid currently (all of our node replacement is m->1, never m->n)
	if len(results.NewNodeClaims) > 1 {
		return pscheduling.Results{}, NewValidationError(fmt.Errorf("scheduling simulation produced new results"))
	}

	// we now know that scheduling simulation wants to create one new node
	if len(cmd.Replacements) == 0 {
		// but we weren't expecting any new NodeClaims, so this is invalid
		return pscheduling.Results{}, NewValidationError(fmt.Errorf("scheduling simulation produced new results"))
	}

	// We know that the scheduling simulation wants to create a new node and that the command we are verifying wants
	// to create a new node. The scheduling simulation doesn't apply any filtering to instance types, so it may include
	// instance types that we don't want to launch which were filtered out when the lifecycleCommand was created.  To
	// check if our lifecycleCommand is valid, we just want to ensure that the list of instance types we are considering
	// creating are a subset of what scheduling says we should create.  We check for a subset since the scheduling
	// simulation here does no price filtering, so it will include more expensive types.
	//
	// This is necessary since consolidation only wants cheaper NodeClaims.  Suppose consolidation determined we should delete
	// a 4xlarge and replace it with a 2xlarge. If things have changed and the scheduling simulation we just performed
	// now says that we need to launch a 4xlarge. It's still launching the correct number of NodeClaims, but it's just
	// as expensive or possibly more so we shouldn't validate.
	if !instanceTypesAreSubset(cmd.Replacements[0].InstanceTypeOptions, results.NewNodeClaims[0].InstanceTypeOptions) {
		return pscheduling.Results{}, NewValidationError(fmt.Errorf("scheduling simulation produced new results"))
	}

	// Now we know:
	// - current scheduling simulation says to create a new node with types T = {T_0, T_1, ..., T_n}
	// - our lifecycle command says to create a node with types {U_0, U_1, ..., U_n} where U is a subset of T
	return results, nil
}
