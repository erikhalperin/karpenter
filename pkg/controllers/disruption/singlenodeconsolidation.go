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
	"sort"
	"strings"
	"sync"

	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/operator/options"
)

const SingleNodeConsolidationType = "single"

// SingleNodeConsolidation is the consolidation controller that performs single-node consolidation.
type SingleNodeConsolidation struct {
	consolidation
	PreviouslyUnseenNodePools sets.Set[string]
	Validator
}

func NewSingleNodeConsolidation(c consolidation) *SingleNodeConsolidation {
	return &SingleNodeConsolidation{
		consolidation:             c,
		PreviouslyUnseenNodePools: sets.New[string](),
		Validator:                 NewSingleConsolidationValidator(c),
	}
}

// ComputeCommand generates a disruption command given candidates
// nolint:gocyclo
func (s *SingleNodeConsolidation) ComputeCommand(ctx context.Context, disruptionBudgetMapping map[string]int, candidates ...*Candidate) (Command, error) {
	if s.IsConsolidated() {
		return Command{}, nil
	}
	candidates = s.SortCandidates(ctx, candidates)

	allNodePoolNames := lo.Keys(disruptionBudgetMapping)
	nodepoolGroup := buildNodepoolGroups(ctx, candidates, allNodePoolNames)
	if nodepoolGroup != nil {
		return s.consolidateByGroup(ctx, disruptionBudgetMapping, nodepoolGroup)
	}

	cmd, unseen, constrained, err := s.computeSingleNodeCommand(ctx, candidates, disruptionBudgetMapping, nil, "", nil)
	if err != nil {
		return Command{}, err
	}
	if !constrained && cmd.Decision() == NoOpDecision {
		s.markConsolidated()
	}
	s.PreviouslyUnseenNodePools = unseen
	return cmd, nil
}

type singleNodeResult struct {
	cmd                  Command
	unseenNodePools      sets.Set[string]
	constrainedByBudgets bool
}

// computeSingleNodeCommand is the core single-node consolidation loop for a set of candidates.
// It does not modify any shared state — callers are responsible for updating PreviouslyUnseenNodePools
// and calling markConsolidated based on the returned values.
// nolint:gocyclo
func (s *SingleNodeConsolidation) computeSingleNodeCommand(ctx context.Context, candidates []*Candidate, disruptionBudgetMapping map[string]int, nodepools sets.Set[string], groupName string, schedCtx *pscheduling.SchedulerContext) (Command, sets.Set[string], bool, error) {
	timeout := s.clock.Now().Add(options.FromContext(ctx).SingleNodeConsolidationTimeout)
	constrainedByBudgets := false

	unseenNodePools := sets.New(lo.Map(candidates, func(c *Candidate, _ int) string { return c.NodePool.Name })...)

	if schedCtx == nil {
		var err error
		schedCtx, err = s.provisioner.ResolveSchedulerContext(ctx)
		if err != nil {
			return Command{}, unseenNodePools, false, fmt.Errorf("resolving scheduler context, %w", err)
		}
	}

	for i, candidate := range candidates {
		if s.clock.Now().After(timeout) {
			ConsolidationTimeoutsTotal.Inc(map[string]string{ConsolidationTypeLabel: s.ConsolidationType()})
			if log.FromContext(ctx).V(1).Enabled() {
				detailCount := i
				if detailCount > 10 {
					detailCount = 10
				}
				log.FromContext(ctx).V(1).Info(fmt.Sprintf("abandoning single-node consolidation due to timeout after evaluating %d candidates (showing first %d)", i, detailCount), "candidates", candidateDetails(candidates[:detailCount]))
			}
			return Command{}, unseenNodePools, constrainedByBudgets, nil
		}
		unseenNodePools.Delete(candidate.NodePool.Name)

		if disruptionBudgetMapping[candidate.NodePool.Name] == 0 {
			constrainedByBudgets = true
			continue
		}
		if len(candidate.reschedulablePods) == 0 {
			continue
		}

		cmd, err := s.computeConsolidation(ctx, schedCtx, nodepools, groupName, candidate)
		if err != nil {
			log.FromContext(ctx).Error(err, "failed computing consolidation")
			continue
		}
		if cmd.Decision() == NoOpDecision {
			continue
		}
		if cmd, err = s.Validate(ctx, cmd, consolidationTTL); err != nil {
			if IsValidationError(err) {
				log.FromContext(ctx).V(1).WithValues(cmd.LogValues()...).Info(fmt.Sprintf("abandoning single-node consolidation attempt due to pod churn, command is no longer valid: %s", err))
				return Command{}, unseenNodePools, constrainedByBudgets, nil
			}
			return Command{}, unseenNodePools, constrainedByBudgets, fmt.Errorf("validating consolidation, %w", err)
		}
		return cmd, unseenNodePools, constrainedByBudgets, nil
	}

	return Command{}, unseenNodePools, constrainedByBudgets, nil
}

func (s *SingleNodeConsolidation) consolidateByGroup(ctx context.Context, disruptionBudgetMapping map[string]int, nodepoolGroups map[string]*nodepoolGroup) (Command, error) {
	groupCounts := make(map[string]int, len(nodepoolGroups))
	for name, group := range nodepoolGroups {
		groupCounts[name] = len(group.Candidates)
	}
	log.FromContext(ctx).Info("single-node group consolidation: starting", "candidates", groupCounts)
	if s.PreviouslyUnseenNodePools.Len() != 0 {
		log.FromContext(ctx).V(1).Info(fmt.Sprintf("prioritizing nodepools that have not yet been considered due to timeouts in previous runs: %s", strings.Join(s.PreviouslyUnseenNodePools.UnsortedList(), ", ")))
	}

	schedCtx, err := s.provisioner.ResolveSchedulerContext(ctx)
	if err != nil {
		return Command{}, fmt.Errorf("resolving scheduler context, %w", err)
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	var results []singleNodeResult
	errs := make(chan error, len(nodepoolGroups))
	for groupName, group := range nodepoolGroups {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sorted := s.SortCandidates(ctx, group.Candidates)
			cmd, unseen, constrained, err := s.computeSingleNodeCommand(ctx, sorted, disruptionBudgetMapping, group.NodePools, groupName, schedCtx)
			if err != nil {
				errs <- err
				return
			}
			mu.Lock()
			results = append(results, singleNodeResult{
				cmd:                  cmd,
				unseenNodePools:      unseen,
				constrainedByBudgets: constrained,
			})
			mu.Unlock()
			if cmd.Decision() != NoOpDecision {
				log.FromContext(ctx).Info(fmt.Sprintf("single-node group consolidation: %s found candidate %s", groupName, cmd.Candidates[0].Name()))
			} else {
				log.FromContext(ctx).V(1).Info(fmt.Sprintf("single-node group consolidation: %s found no candidate", groupName))
			}
		}()
	}
	wg.Wait()
	close(errs)
	var consolidationErrs []error
	for err := range errs {
		consolidationErrs = append(consolidationErrs, err)
	}
	if err := errors.Join(consolidationErrs...); err != nil {
		return Command{}, err
	}

	// Merge unseen nodepools and constrained flags from all goroutines
	anyConstrained := false
	mergedUnseen := sets.New[string]()
	var groupCommands []Command
	for _, r := range results {
		mergedUnseen = mergedUnseen.Union(r.unseenNodePools)
		if r.constrainedByBudgets {
			anyConstrained = true
		}
		if r.cmd.Decision() != NoOpDecision {
			groupCommands = append(groupCommands, r.cmd)
		}
	}
	s.PreviouslyUnseenNodePools = mergedUnseen

	if len(groupCommands) == 0 {
		if !anyConstrained {
			s.markConsolidated()
		}
		return Command{}, nil
	}

	// Combine all group commands
	combined := Command{Method: s}
	for _, cmd := range groupCommands {
		combined.Candidates = append(combined.Candidates, cmd.Candidates...)
		combined.Replacements = append(combined.Replacements, cmd.Replacements...)
		combined.Results.NewNodeClaims = append(combined.Results.NewNodeClaims, cmd.Results.NewNodeClaims...)
		combined.Results.ExistingNodes = append(combined.Results.ExistingNodes, cmd.Results.ExistingNodes...)
	}

	return combined, nil
}

func (s *SingleNodeConsolidation) Reason() v1.DisruptionReason {
	return v1.DisruptionReasonUnderutilized
}

func (s *SingleNodeConsolidation) Class() string {
	return GracefulDisruptionClass
}

func (s *SingleNodeConsolidation) ConsolidationType() string {
	return SingleNodeConsolidationType
}

// SortCandidates sort/buckets nodes in three ways:
// 1) Globally, bucket nodes into 2: nodes that have pods with >0 priority (important system pods like dns),
// and nodes that don't
// 2) Within each of those two buckets, sort pods by weighted utilization, where the weights are
// derived from cluster-wide resource pressure
// 3) Group by nodepool, and interleave candidates from each nodepool. This can partially break
// utilization sorting from above, where we could have e.g. [{nodepool A, 5%}, {nodepool B, 90%},
// {nodepool A, 7%}. It also prioritizes nodepools that timed out in previous runs
func (s *SingleNodeConsolidation) SortCandidates(ctx context.Context, candidates []*Candidate) []*Candidate {
	sort.Slice(candidates, func(i int, j int) bool {
		return candidateLess(candidates[i], candidates[j], s.weights.cpuWeight, s.weights.memWeight)
	})

	return s.shuffleCandidates(lo.GroupBy(candidates, func(c *Candidate) string { return c.NodePool.Name }))
}

func (s *SingleNodeConsolidation) shuffleCandidates(nodePoolCandidates map[string][]*Candidate) []*Candidate {
	var result []*Candidate
	// Prioritize unseen nodepools, but only those that have candidates in this batch
	var sortedNodePools []string
	for _, np := range s.PreviouslyUnseenNodePools.UnsortedList() {
		if _, ok := nodePoolCandidates[np]; ok {
			sortedNodePools = append(sortedNodePools, np)
		}
	}
	sortedNodePools = append(sortedNodePools, lo.Filter(lo.Keys(nodePoolCandidates), func(nodePoolName string, _ int) bool {
		return !s.PreviouslyUnseenNodePools.Has(nodePoolName)
	})...)

	// Find the maximum number of candidates in any nodepool
	maxCandidatesPerNodePool := lo.MaxBy(lo.Values(nodePoolCandidates), func(a, b []*Candidate) bool {
		return len(a) > len(b)
	})

	// Interweave candidates from different nodepools
	for i := range maxCandidatesPerNodePool {
		for _, nodePoolName := range sortedNodePools {
			if i < len(nodePoolCandidates[nodePoolName]) {
				result = append(result, nodePoolCandidates[nodePoolName][i])
			}
		}
	}

	return result
}
