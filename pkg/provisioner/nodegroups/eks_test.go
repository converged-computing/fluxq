package nodegroups

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/autoscaling"
	asgtypes "github.com/aws/aws-sdk-go-v2/service/autoscaling/types"
	"github.com/aws/aws-sdk-go-v2/service/eks"
	ekstypes "github.com/aws/aws-sdk-go-v2/service/eks/types"
)

type fakeEKS struct {
	groups map[string]*ekstypes.Nodegroup
}

func (f *fakeEKS) ListNodegroups(_ context.Context, in *eks.ListNodegroupsInput, _ ...func(*eks.Options)) (*eks.ListNodegroupsOutput, error) {
	// Two pages, to see that both are read.
	if in.NextToken == nil {
		return &eks.ListNodegroupsOutput{Nodegroups: []string{"c7a", "c7a-spot"}, NextToken: aws.String("more")}, nil
	}
	return &eks.ListNodegroupsOutput{Nodegroups: []string{"mixed", "making"}}, nil
}

func (f *fakeEKS) DescribeNodegroup(_ context.Context, in *eks.DescribeNodegroupInput, _ ...func(*eks.Options)) (*eks.DescribeNodegroupOutput, error) {
	return &eks.DescribeNodegroupOutput{Nodegroup: f.groups[*in.NodegroupName]}, nil
}

type fakeASG struct {
	set        map[string]int32
	activities []asgtypes.Activity
	ends       map[string]time.Time
	instances  map[string][]asgtypes.Instance // by scaling group
	terminated []string
	busy       int // this many terminations are turned away first
}

// As AWS does: the instance is taken out of service and the group's desired
// size lowered by one; an instance that is not in service is refused.
func (f *fakeASG) TerminateInstanceInAutoScalingGroup(_ context.Context, in *autoscaling.TerminateInstanceInAutoScalingGroupInput, _ ...func(*autoscaling.Options)) (*autoscaling.TerminateInstanceInAutoScalingGroupOutput, error) {
	if !*in.ShouldDecrementDesiredCapacity {
		panic("an instance terminated without lowering the group's size is started again")
	}
	if f.busy > 0 {
		f.busy--
		return nil, errors.New("ScalingActivityInProgress")
	}
	for name, list := range f.instances {
		for i := range list {
			if *list[i].InstanceId == *in.InstanceId {
				if list[i].LifecycleState != asgtypes.LifecycleStateInService {
					return nil, errors.New("ValidationError: the instance is not in service")
				}
				list[i].LifecycleState = asgtypes.LifecycleStateTerminating
				f.set[name]--
				f.terminated = append(f.terminated, *in.InstanceId)
				return &autoscaling.TerminateInstanceInAutoScalingGroupOutput{}, nil
			}
		}
	}
	return nil, errors.New("ValidationError: Instance Id not found")
}

func (f *fakeASG) DescribeAutoScalingGroups(_ context.Context, in *autoscaling.DescribeAutoScalingGroupsInput, _ ...func(*autoscaling.Options)) (*autoscaling.DescribeAutoScalingGroupsOutput, error) {
	out := &autoscaling.DescribeAutoScalingGroupsOutput{}
	for _, name := range in.AutoScalingGroupNames {
		out.AutoScalingGroups = append(out.AutoScalingGroups, asgtypes.AutoScalingGroup{AutoScalingGroupName: aws.String(name), DesiredCapacity: aws.Int32(f.set[name]),
			Instances: f.instances[name]})
	}
	return out, nil
}

func (f *fakeASG) PutScheduledUpdateGroupAction(_ context.Context, in *autoscaling.PutScheduledUpdateGroupActionInput, _ ...func(*autoscaling.Options)) (*autoscaling.PutScheduledUpdateGroupActionOutput, error) {
	if *in.ScheduledActionName != "fluxq-fleet-end" || *in.DesiredCapacity != 0 {
		panic("not the fleet's end")
	}
	f.ends[*in.AutoScalingGroupName] = *in.StartTime
	return &autoscaling.PutScheduledUpdateGroupActionOutput{}, nil
}

func (f *fakeASG) SetDesiredCapacity(_ context.Context, in *autoscaling.SetDesiredCapacityInput, _ ...func(*autoscaling.Options)) (*autoscaling.SetDesiredCapacityOutput, error) {
	f.set[*in.AutoScalingGroupName] = *in.DesiredCapacity
	return &autoscaling.SetDesiredCapacityOutput{}, nil
}

func (f *fakeASG) DescribeScalingActivities(context.Context, *autoscaling.DescribeScalingActivitiesInput, ...func(*autoscaling.Options)) (*autoscaling.DescribeScalingActivitiesOutput, error) {
	return &autoscaling.DescribeScalingActivitiesOutput{Activities: f.activities}, nil
}

func nodegroup(types []string, capacity ekstypes.CapacityTypes, status ekstypes.NodegroupStatus, asg string, max int32) *ekstypes.Nodegroup {
	return &ekstypes.Nodegroup{InstanceTypes: types, CapacityType: capacity, Status: status,
		ScalingConfig: &ekstypes.NodegroupScalingConfig{MinSize: aws.Int32(0), MaxSize: aws.Int32(max), DesiredSize: aws.Int32(0)},
		Resources:     &ekstypes.NodegroupResources{AutoScalingGroups: []ekstypes.AutoScalingGroup{{Name: aws.String(asg)}}}}
}

func TestEKSGroupsScalingAndFailures(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)
	asg := &fakeASG{set: map[string]int32{}, ends: map[string]time.Time{}, activities: []asgtypes.Activity{
		{ActivityId: aws.String("3"), StatusCode: asgtypes.ScalingActivityStatusCodeFailed, StartTime: aws.Time(t0.Add(time.Minute)),
			StatusMessage: aws.String("Could not launch Spot Instances. UnfulfillableCapacity")},
		{ActivityId: aws.String("2"), StatusCode: asgtypes.ScalingActivityStatusCodeSuccessful, StartTime: aws.Time(t0.Add(time.Minute))},
		{ActivityId: aws.String("1"), StatusCode: asgtypes.ScalingActivityStatusCodeFailed, StartTime: aws.Time(t0.Add(-time.Hour)),
			StatusMessage: aws.String("before")},
	}}
	e := &EKS{Cluster: "potpourri", asg: asg, eks: &fakeEKS{groups: map[string]*ekstypes.Nodegroup{
		"c7a":      nodegroup([]string{"c7a.4xlarge"}, ekstypes.CapacityTypesOnDemand, ekstypes.NodegroupStatusActive, "eks-c7a-1", 4),
		"c7a-spot": nodegroup([]string{"c7a.4xlarge"}, ekstypes.CapacityTypesSpot, ekstypes.NodegroupStatusActive, "eks-c7a-spot-2", 8),
		"mixed":    nodegroup([]string{"c7a.4xlarge", "m7a.4xlarge"}, ekstypes.CapacityTypesSpot, ekstypes.NodegroupStatusActive, "eks-mixed-3", 4),
		"making":   nodegroup([]string{"c7i.8xlarge"}, ekstypes.CapacityTypesOnDemand, ekstypes.NodegroupStatusCreating, "eks-making-4", 4),
	}}}
	groups, err := e.Groups(ctx)
	if err != nil || len(groups) != 2 {
		t.Fatalf("the two active groups of one type: %+v %v", groups, err)
	}
	if g := groups[1]; g.Name != "c7a-spot" || g.Offer() != "c7a.4xlarge:spot" || g.Max != 8 {
		t.Errorf("the Spot group: %+v", g)
	}
	if err := e.Scale(ctx, "c7a-spot", 4); err != nil || asg.set["eks-c7a-spot-2"] != 4 {
		t.Errorf("scaled by its Auto Scaling group: %v %v", asg.set, err)
	}
	// The size asked for is the Auto Scaling group's, not the node group's own (0 here).
	if groups, err = e.Groups(ctx); err != nil || groups[1].Desired != 4 || groups[0].Desired != 0 {
		t.Errorf("what each group is now asked for: %+v %v", groups, err)
	}
	end := t0.Add(2 * time.Hour)
	if err := e.Expire(ctx, "c7a-spot", end.Add(300*time.Millisecond)); err != nil || !asg.ends["eks-c7a-spot-2"].Equal(end) {
		t.Errorf("AWS told when to take the group to zero: %v %v", asg.ends, err)
	}
	if err := e.Scale(ctx, "mixed", 1); err == nil {
		t.Error("a group left out is not scaled")
	}
	fails, err := e.Failures(ctx, "c7a-spot", t0)
	if err != nil || len(fails) != 1 || fails[0].ID != "3" || fails[0].Reason != "Could not launch Spot Instances. UnfulfillableCapacity" {
		t.Errorf("the failure since, in AWS's words: %+v %v", fails, err)
	}
	if e.Selector("c7a") != "eks.amazonaws.com/nodegroup=c7a" {
		t.Error(e.Selector("c7a"))
	}
}

// Instances are removed by name, each lowering the group's size by one, so
// AWS starts none in their place. One that is already terminating, or that
// the group does not have, is passed over; a name that is not an instance's
// is refused.
func TestEKSRemovesNamedInstances(t *testing.T) {
	ctx := context.Background()
	inst := func(id string, st asgtypes.LifecycleState) asgtypes.Instance {
		return asgtypes.Instance{InstanceId: aws.String(id), LifecycleState: st}
	}
	asg := &fakeASG{set: map[string]int32{"eks-c7a-1": 4}, ends: map[string]time.Time{}, instances: map[string][]asgtypes.Instance{
		"eks-c7a-1": {inst("i-0a", asgtypes.LifecycleStateInService), inst("i-0b", asgtypes.LifecycleStateInService),
			inst("i-0c", asgtypes.LifecycleStateTerminating), inst("i-0d", asgtypes.LifecycleStateInService)}}}
	e := &EKS{Cluster: "potpourri", asg: asg, eks: &fakeEKS{groups: map[string]*ekstypes.Nodegroup{
		"c7a": nodegroup([]string{"c7a.4xlarge"}, ekstypes.CapacityTypesOnDemand, ekstypes.NodegroupStatusActive, "eks-c7a-1", 4)}}}
	ids := []string{"aws:///us-east-2a/i-0a", "aws:///us-east-2a/i-0c", "aws:///us-east-2a/i-0gone", "aws:///us-east-2a/i-0d"}
	if err := e.Remove(ctx, "c7a", ids); err != nil {
		t.Fatal(err)
	}
	if len(asg.terminated) != 2 || asg.terminated[0] != "i-0a" || asg.terminated[1] != "i-0d" || asg.set["eks-c7a-1"] != 2 {
		t.Fatalf("the two in service are terminated and the size lowered by two: %v, size %d", asg.terminated, asg.set["eks-c7a-1"])
	}
	// Asked again, nothing is left to do, and that is not an error.
	if err := e.Remove(ctx, "c7a", ids); err != nil || len(asg.terminated) != 2 {
		t.Fatalf("a second removal: %v %v", err, asg.terminated)
	}
	if err := e.Remove(ctx, "c7a", []string{"gce://proj/zone/name"}); err == nil {
		t.Error("a name that is not an EC2 instance's is refused")
	}
	asg.busy = 1
	if err := e.Remove(ctx, "c7a", []string{"aws:///us-east-2a/i-0b"}); err == nil {
		t.Error("what AWS says went wrong is passed on")
	}
}
