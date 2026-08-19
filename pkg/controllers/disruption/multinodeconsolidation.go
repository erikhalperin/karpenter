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
	"math"
	"sync"

	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	scheduler "sigs.k8s.io/karpenter/pkg/scheduling"
)

const MultiNodeConsolidationType = "multi"

type MultiNodeConsolidation struct {
	consolidation
	Validator
}

func NewMultiNodeConsolidation(c consolidation) *MultiNodeConsolidation {
	return &MultiNodeConsolidation{
		consolidation: c,
		Validator:     NewMultiConsolidationValidator(c),
	}
}

func (m *MultiNodeConsolidation) ComputeCommand(ctx context.Context, disruptionBudgetMapping map[string]int, candidates ...*Candidate) (Command, error) {
	if m.IsConsolidated() {
		return Command{}, nil
	}
	candidates = m.sortCandidates(ctx, candidates)

	// Filter out candidates with no reschedulable pods, but but we will limit on the disruption budget
	// after we compute nodes for disruption
	disruptableCandidates := make([]*Candidate, 0, len(candidates))
	for _, candidate := range candidates {
		if len(candidate.reschedulablePods) == 0 {
			continue
		}
		disruptableCandidates = append(disruptableCandidates, candidate)
	}

	allNodePoolNames := lo.Keys(disruptionBudgetMapping)
	nodepoolGroup := buildNodepoolGroups(ctx, disruptableCandidates, allNodePoolNames)
	if nodepoolGroup != nil {
		cmd, hadCandidates, err := m.consolidateByGroup(ctx, disruptableCandidates, disruptionBudgetMapping, nodepoolGroup)
		if err != nil {
			return Command{}, err
		}
		if cmd.Decision() == NoOpDecision && !hadCandidates {
			m.markConsolidated()
		}
		return cmd, nil
	}

	// Only consider a maximum batch of NodeClaims to save on computation.
	maxParallel := lo.Clamp(len(disruptableCandidates), 0, options.FromContext(ctx).MultiNodeConsolidationMaxCandidates)
	cmd, err := m.firstNConsolidationOption(ctx, disruptableCandidates, maxParallel, nil, "", nil)
	if err != nil {
		return Command{}, err
	}

	trimmedByBudget := false
	if cmd.Decision() != NoOpDecision {
		cmd, trimmedByBudget, err = m.enforceBudgets(ctx, cmd, disruptionBudgetMapping)
		if err != nil {
			return Command{}, err
		}
	}

	if cmd.Decision() == NoOpDecision {
		if !trimmedByBudget {
			m.markConsolidated()
		}
		return cmd, nil
	}

	if cmd, err = m.Validate(ctx, cmd, consolidationTTL); err != nil {
		if IsValidationError(err) {
			log.FromContext(ctx).V(1).WithValues(cmd.LogValues()...).Info(fmt.Sprintf("abandoning multi-node consolidation attempt due to pod churn, command is no longer valid: %s", err))
			return Command{}, nil
		}
		return Command{}, fmt.Errorf("validating consolidation, %w", err)
	}
	return cmd, nil
}

// enforceBudgets trims a consolidation command to fit within disruption budgets. If candidates are trimmed, the trimmed set is resimulated
func (m *MultiNodeConsolidation) enforceBudgets(ctx context.Context, cmd Command, budgets map[string]int) (Command, bool, error) {
	var trimmed []*Candidate
	for _, c := range cmd.Candidates {
		if budgets[c.NodePool.Name] <= 0 {
			continue
		}
		trimmed = append(trimmed, c)
		budgets[c.NodePool.Name]--
	}

	if len(trimmed) == len(cmd.Candidates) {
		return cmd, false, nil
	}
	if len(trimmed) < 2 {
		return Command{}, true, nil
	}

	log.FromContext(ctx).Info(fmt.Sprintf("trimmed multi-node consolidation from %d to %d candidates due to disruption budgets", len(cmd.Candidates), len(trimmed)))

	newCmd, err := m.computeConsolidation(ctx, nil, cmd.Nodepools, cmd.Group, trimmed...)
	if err != nil {
		return Command{}, true, err
	}
	if newCmd.Decision() == ReplaceDecision {
		newCmd.Replacements[0].InstanceTypeOptions, err = filterOutSameType(newCmd.Replacements[0], trimmed)
		if err != nil || len(newCmd.Replacements[0].InstanceTypeOptions) == 0 {
			return Command{}, true, nil
		}
	}
	return newCmd, true, nil
}

// firstNConsolidationOption looks at the first N NodeClaims to determine if they can all be consolidated at once.  The
// NodeClaims are sorted by increasing disruption order which correlates to likelihood of being able to consolidate the node
// nolint:gocyclo
func (m *MultiNodeConsolidation) firstNConsolidationOption(ctx context.Context, candidates []*Candidate, max int, nodepools sets.Set[string], groupName string, schedCtx *pscheduling.SchedulerContext) (Command, error) {
	// we always operate on at least two NodeClaims at once, for single NodeClaims standard consolidation will find all solutions
	if len(candidates) < 2 {
		return Command{}, nil
	}
	min := 1
	if len(candidates) <= max {
		max = len(candidates) - 1
	}

	if schedCtx == nil {
		var err error
		schedCtx, err = m.provisioner.ResolveSchedulerContext(ctx)
		if err != nil {
			return Command{}, fmt.Errorf("resolving scheduler context, %w", err)
		}
	}

	lastSavedCommand := Command{}
	// Set a timeout
	timeoutCtx, cancel := context.WithTimeout(ctx, options.FromContext(ctx).MultiNodeConsolidationTimeout)
	defer cancel()
	for min <= max {
		mid := (min + max) / 2
		candidatesToConsolidate := candidates[0 : mid+1]

		// Pass the timeout context to ensure sub-operations can be canceled
		cmd, err := m.computeConsolidation(timeoutCtx, schedCtx, nodepools, groupName, candidatesToConsolidate...)
		// context deadline exceeded will return to the top of the loop and either return nothing or the last saved command
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				ConsolidationTimeoutsTotal.Inc(map[string]string{ConsolidationTypeLabel: m.ConsolidationType()})
				if lastSavedCommand.Candidates == nil {
					log.FromContext(ctx).V(1).Info(fmt.Sprintf("failed to find a multi-node consolidation after timeout, last considered batch had %d", (min+max)/2))
					return Command{}, nil
				}
				log.FromContext(ctx).V(1).WithValues(lastSavedCommand.LogValues()...).Info("stopping multi-node consolidation after timeout, returning last valid command")
				return lastSavedCommand, nil

			}
			return Command{}, err
		}

		// ensure that the action is sensical for replacements, see explanation on filterOutSameType for why this is
		// required
		replacementHasValidInstanceTypes := false
		if cmd.Decision() == ReplaceDecision {
			cmd.Replacements[0].InstanceTypeOptions, err = filterOutSameType(cmd.Replacements[0], candidatesToConsolidate)
			replacementHasValidInstanceTypes = len(cmd.Replacements[0].InstanceTypeOptions) > 0 && err == nil
		}

		// replacementHasValidInstanceTypes will be false if the replacement action has valid instance types remaining after filtering.
		if replacementHasValidInstanceTypes || cmd.Decision() == DeleteDecision {
			// We can consolidate NodeClaims [0,mid]
			lastSavedCommand = cmd
			min = mid + 1
		} else {
			max = mid - 1
		}
	}
	return lastSavedCommand, nil
}

func (m *MultiNodeConsolidation) consolidateByGroup(ctx context.Context, candidates []*Candidate, disruptionBudgetMapping map[string]int, nodepoolGroups map[string]*nodepoolGroup) (Command, bool, error) {
	groupCounts := make(map[string]int, len(nodepoolGroups))
	for name, group := range nodepoolGroups {
		groupCounts[name] = len(group.Candidates)
	}
	log.FromContext(ctx).Info("group consolidation: starting", "candidates", groupCounts)

	schedCtx, err := m.provisioner.ResolveSchedulerContext(ctx)
	if err != nil {
		return Command{}, false, fmt.Errorf("resolving scheduler context, %w", err)
	}

	// Compute per-group consolidation in parallel
	var wg sync.WaitGroup
	var mu sync.Mutex
	var groupCommands []Command
	errs := make(chan error, len(nodepoolGroups))
	for groupName, group := range nodepoolGroups {
		wg.Add(1)
		go func() {
			defer wg.Done()
			maxParallel := lo.Clamp(len(group.Candidates), 0, options.FromContext(ctx).MultiNodeConsolidationMaxCandidates)
			if log.FromContext(ctx).V(1).Enabled() {
				considered := group.Candidates
				if maxParallel < len(considered) {
					considered = considered[:maxParallel]
				}
				detailCount := len(considered)
				if detailCount > 10 {
					detailCount = 10
				}
				log.FromContext(ctx).V(1).Info(fmt.Sprintf("group consolidation: %s considering %d/%d candidates (showing first %d)", groupName, len(considered), len(group.Candidates), detailCount),
					"candidateDetails", candidateDetails(considered[:detailCount]))
			}
			cmd, err := m.firstNConsolidationOption(ctx, group.Candidates, maxParallel, group.NodePools, groupName, schedCtx)
			if err != nil {
				errs <- err
				return
			}
			if cmd.Decision() == NoOpDecision {
				log.FromContext(ctx).V(1).Info(fmt.Sprintf("group consolidation: %s found no multi-node consolidation option", groupName), "candidates", len(group.Candidates))
				return
			}
			mu.Lock()
			groupCommands = append(groupCommands, cmd)
			mu.Unlock()
			log.FromContext(ctx).Info(fmt.Sprintf("group consolidation: %s computed", groupName), "candidates-to-disrupt", len(cmd.Candidates))
		}()
	}
	wg.Wait()
	close(errs)
	var consolidationErrs []error
	for err := range errs {
		consolidationErrs = append(consolidationErrs, err)
	}
	if err := errors.Join(consolidationErrs...); err != nil {
		return Command{}, false, err
	}

	if len(groupCommands) == 0 {
		log.FromContext(ctx).Info("group consolidation: found no candidates to disrupt")
		return Command{}, false, nil
	}

	var validatedCommands []Command
	errs = make(chan error, len(groupCommands))
	for _, groupCommand := range groupCommands {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Because NodePools are limited to a single group, we can calculate the disruption budget independently per group
			budgetCopy := make(map[string]int, len(disruptionBudgetMapping))
			for k, v := range disruptionBudgetMapping {
				budgetCopy[k] = v
			}
			budgeted, _, budgetErr := m.enforceBudgets(ctx, groupCommand, budgetCopy)
			if budgetErr != nil {
				errs <- budgetErr
				return
			}
			if budgeted.Decision() == NoOpDecision {
				return
			}
			validated, err := m.Validate(ctx, budgeted, consolidationTTL)
			if err != nil {
				if IsValidationError(err) {
					log.FromContext(ctx).Info(fmt.Sprintf("group consolidation: %s failed validation: %s", groupCommand.Group, err))
					return
				}
				errs <- err
				return
			}
			mu.Lock()
			validatedCommands = append(validatedCommands, validated)
			mu.Unlock()
		}()
	}
	wg.Wait()
	close(errs)
	var nonValidationErrs []error
	for err := range errs {
		nonValidationErrs = append(nonValidationErrs, err)
	}
	if err := errors.Join(nonValidationErrs...); err != nil {
		return Command{}, true, err
	}

	if len(validatedCommands) == 0 {
		log.FromContext(ctx).Info("group consolidation: all groups failed validation")
		return Command{}, true, nil
	}

	// Combine validated commands
	combined := Command{Method: m}
	validatedGroups := make([]string, 0, len(validatedCommands))
	for _, cmd := range validatedCommands {
		combined.Candidates = append(combined.Candidates, cmd.Candidates...)
		combined.Replacements = append(combined.Replacements, cmd.Replacements...)
		combined.Results.NewNodeClaims = append(combined.Results.NewNodeClaims, cmd.Results.NewNodeClaims...)
		combined.Results.ExistingNodes = append(combined.Results.ExistingNodes, cmd.Results.ExistingNodes...)
		validatedGroups = append(validatedGroups, cmd.Group)
	}

	log.FromContext(ctx).Info(fmt.Sprintf("group consolidation: combined %d groups", len(validatedCommands)),
		"groups", validatedGroups,
		"candidates-to-disrupt", len(combined.Candidates),
		"replacements", len(combined.Replacements))

	return combined, true, nil
}

// filterOutSameType filters out instance types that are more expensive than the cheapest instance type that is being
// consolidated if the list of replacement instance types include one of the instance types that is being removed
//
// This handles the following potential consolidation result:
// NodeClaims=[t3a.2xlarge, t3a.2xlarge, t3a.small] -> 1 of t3a.small, t3a.xlarge, t3a.2xlarge
//
// In this case, we shouldn't perform this consolidation at all.  This is equivalent to just
// deleting the 2x t3a.xlarge NodeClaims.  This code will identify that t3a.small is in both lists and filter
// out any instance type that is the same or more expensive than the t3a.small
//
// For another scenario:
// NodeClaims=[t3a.2xlarge, t3a.2xlarge, t3a.small] -> 1 of t3a.nano, t3a.small, t3a.xlarge, t3a.2xlarge
//
// This code sees that t3a.small is the cheapest type in both lists and filters it and anything more expensive out
// leaving the valid consolidation:
// NodeClaims=[t3a.2xlarge, t3a.2xlarge, t3a.small] -> 1 of t3a.nano
func filterOutSameType(replacement *Replacement, consolidate []*Candidate) ([]*cloudprovider.InstanceType, error) {
	existingInstanceTypes := sets.New[string]()
	pricesByInstanceType := map[string]float64{}

	// get the price of the cheapest node that we currently are considering deleting indexed by instance type
	for _, c := range consolidate {
		existingInstanceTypes.Insert(c.instanceType.Name)
		compatibleOfferings := c.instanceType.Offerings.Compatible(scheduler.NewLabelRequirements(c.StateNode.Labels()))
		if len(compatibleOfferings) == 0 {
			continue
		}
		existingPrice, ok := pricesByInstanceType[c.instanceType.Name]
		if !ok {
			existingPrice = math.MaxFloat64
		}
		if p := compatibleOfferings.Cheapest().Price; p < existingPrice {
			pricesByInstanceType[c.instanceType.Name] = p
		}
	}

	maxPrice := math.MaxFloat64
	for _, it := range replacement.InstanceTypeOptions {
		// we are considering replacing multiple NodeClaims with a single NodeClaim of one of the same types, so the replacement
		// node must be cheaper than the price of the existing node, or we should just keep that one and do a
		// deletion only to reduce cluster disruption (fewer pods will re-schedule).
		if existingInstanceTypes.Has(it.Name) {
			if pricesByInstanceType[it.Name] < maxPrice {
				maxPrice = pricesByInstanceType[it.Name]
			}
		}
	}
	// swallow the error since we don't allow min values to impact reschedulability in multi node claim
	var err error
	replacement.NodeClaim, err = replacement.NodeClaim.RemoveInstanceTypeOptionsByPriceAndMinValues(replacement.Requirements, maxPrice)
	if err != nil {
		return nil, err
	}
	return replacement.InstanceTypeOptions, nil
}

func (m *MultiNodeConsolidation) Reason() v1.DisruptionReason {
	return v1.DisruptionReasonUnderutilized
}

func (m *MultiNodeConsolidation) Class() string {
	return GracefulDisruptionClass
}

func (m *MultiNodeConsolidation) ConsolidationType() string {
	return MultiNodeConsolidationType
}
