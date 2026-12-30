package nodegroups

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/autoscaling"
	"github.com/aws/aws-sdk-go-v2/service/eks"
	ekstypes "github.com/aws/aws-sdk-go-v2/service/eks/types"
)

// What is used of AWS, so that tests can stand in for it.
type eksAPI interface {
	ListNodegroups(ctx context.Context, in *eks.ListNodegroupsInput, opts ...func(*eks.Options)) (*eks.ListNodegroupsOutput, error)
	DescribeNodegroup(ctx context.Context, in *eks.DescribeNodegroupInput, opts ...func(*eks.Options)) (*eks.DescribeNodegroupOutput, error)
}

type asgAPI interface {
	SetDesiredCapacity(ctx context.Context, in *autoscaling.SetDesiredCapacityInput, opts ...func(*autoscaling.Options)) (*autoscaling.SetDesiredCapacityOutput, error)
	DescribeAutoScalingGroups(ctx context.Context, in *autoscaling.DescribeAutoScalingGroupsInput, opts ...func(*autoscaling.Options)) (*autoscaling.DescribeAutoScalingGroupsOutput, error)
	PutScheduledUpdateGroupAction(ctx context.Context, in *autoscaling.PutScheduledUpdateGroupActionInput, opts ...func(*autoscaling.Options)) (*autoscaling.PutScheduledUpdateGroupActionOutput, error)
	DescribeScalingActivities(ctx context.Context, in *autoscaling.DescribeScalingActivitiesInput, opts ...func(*autoscaling.Options)) (*autoscaling.DescribeScalingActivitiesOutput, error)
	TerminateInstanceInAutoScalingGroup(ctx context.Context, in *autoscaling.TerminateInstanceInAutoScalingGroupInput, opts ...func(*autoscaling.Options)) (*autoscaling.TerminateInstanceInAutoScalingGroupOutput, error)
}

// EKS is the Scaler of an EKS cluster's managed node groups.
//
// A group is scaled by the desired capacity of the Auto Scaling group under
// it, as the Kubernetes cluster autoscaler does: it takes effect at once,
// where a change to the node group's own configuration is an update that
// must finish before the next can start. The group's smallest and largest
// sizes are not touched, and AWS refuses a size outside them.
//
// Credentials are the AWS SDK's usual ones (environment, shared config,
// instance role). They need eks:ListNodegroups, eks:DescribeNodegroup,
// autoscaling:DescribeAutoScalingGroups, autoscaling:SetDesiredCapacity,
// autoscaling:PutScheduledUpdateGroupAction and
// autoscaling:DescribeScalingActivities, and nothing that creates or
// deletes a cluster, a group or an instance.
type EKS struct {
	Cluster string
	Region  string
	eks     eksAPI
	asg     asgAPI

	mu  sync.Mutex
	asz map[string]string // node group -> its Auto Scaling group
}

func NewEKS(ctx context.Context, region, cluster string) (*EKS, error) {
	if cluster == "" {
		return nil, errors.New("an EKS cluster's name is needed")
	}
	var opts []func(*config.LoadOptions) error
	if region != "" {
		opts = append(opts, config.WithRegion(region))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("AWS credentials: %w", err)
	}
	return &EKS{Cluster: cluster, Region: cfg.Region, eks: eks.NewFromConfig(cfg), asg: autoscaling.NewFromConfig(cfg)}, nil
}

func (e *EKS) Name() string { return "EKS cluster " + e.Cluster }

func (e *EKS) Selector(group string) string { return "eks.amazonaws.com/nodegroup=" + group }

// Groups are the cluster's managed node groups of one instance type that
// are active. A group of several types is left out: it cannot be asked for
// a type. Desired is the Auto Scaling group's, which is what is scaled
// here; the node group's own figure does not follow it.
func (e *EKS) Groups(ctx context.Context) ([]Group, error) {
	var names []string
	var token *string
	for {
		out, err := e.eks.ListNodegroups(ctx, &eks.ListNodegroupsInput{ClusterName: &e.Cluster, NextToken: token})
		if err != nil {
			return nil, err
		}
		names = append(names, out.Nodegroups...)
		if token = out.NextToken; token == nil {
			break
		}
	}
	sort.Strings(names)
	var groups []Group
	asz := map[string]string{}
	for _, name := range names {
		out, err := e.eks.DescribeNodegroup(ctx, &eks.DescribeNodegroupInput{ClusterName: &e.Cluster, NodegroupName: aws.String(name)})
		if err != nil {
			return nil, err
		}
		ng := out.Nodegroup
		if ng == nil || ng.Status != ekstypes.NodegroupStatusActive || len(ng.InstanceTypes) != 1 ||
			ng.ScalingConfig == nil || ng.Resources == nil || len(ng.Resources.AutoScalingGroups) != 1 {
			continue
		}
		asz[name] = aws.ToString(ng.Resources.AutoScalingGroups[0].Name)
		groups = append(groups, Group{Name: name, Type: ng.InstanceTypes[0], Spot: ng.CapacityType == ekstypes.CapacityTypesSpot,
			Min: int(aws.ToInt32(ng.ScalingConfig.MinSize)), Max: int(aws.ToInt32(ng.ScalingConfig.MaxSize)),
			Desired: int(aws.ToInt32(ng.ScalingConfig.DesiredSize))})
	}
	desired := map[string]int{}
	var all []string
	for _, g := range groups {
		all = append(all, asz[g.Name])
	}
	for len(all) > 0 {
		n := min(len(all), 50)
		var token *string
		for {
			out, err := e.asg.DescribeAutoScalingGroups(ctx, &autoscaling.DescribeAutoScalingGroupsInput{
				AutoScalingGroupNames: all[:n], MaxRecords: aws.Int32(100), NextToken: token})
			if err != nil {
				return nil, err
			}
			for _, a := range out.AutoScalingGroups {
				desired[aws.ToString(a.AutoScalingGroupName)] = int(aws.ToInt32(a.DesiredCapacity))
			}
			if token = out.NextToken; token == nil {
				break
			}
		}
		all = all[n:]
	}
	for i := range groups {
		groups[i].Desired = desired[asz[groups[i].Name]]
	}
	e.mu.Lock()
	e.asz = asz
	e.mu.Unlock()
	return groups, nil
}

func (e *EKS) scalingGroup(ctx context.Context, group string) (string, error) {
	e.mu.Lock()
	name, known := e.asz[group], e.asz != nil
	e.mu.Unlock()
	if name == "" && !known {
		if _, err := e.Groups(ctx); err != nil {
			return "", err
		}
		e.mu.Lock()
		name = e.asz[group]
		e.mu.Unlock()
	}
	if name == "" {
		return "", fmt.Errorf("%s has no usable node group %s", e.Name(), group)
	}
	return name, nil
}

func (e *EKS) Scale(ctx context.Context, group string, n int) error {
	name, err := e.scalingGroup(ctx, group)
	if err != nil {
		return err
	}
	_, err = e.asg.SetDesiredCapacity(ctx, &autoscaling.SetDesiredCapacityInput{
		AutoScalingGroupName: &name, DesiredCapacity: aws.Int32(int32(n)), HonorCooldown: aws.Bool(false)})
	return err
}

// Remove terminates these instances of the group and lowers its desired
// size by one for each, so AWS starts none in their place. An instance is
// named by its node's provider ID ("aws:///us-east-2a/i-0abc..."). One the
// group no longer has in service (already terminating, or gone) is passed
// over: AWS refuses to terminate it twice.
func (e *EKS) Remove(ctx context.Context, group string, instances []string) error {
	name, err := e.scalingGroup(ctx, group)
	if err != nil {
		return err
	}
	out, err := e.asg.DescribeAutoScalingGroups(ctx, &autoscaling.DescribeAutoScalingGroupsInput{AutoScalingGroupNames: []string{name}})
	if err != nil {
		return err
	}
	live := map[string]bool{}
	for _, g := range out.AutoScalingGroups {
		for _, i := range g.Instances {
			if st := string(i.LifecycleState); !strings.HasPrefix(st, "Terminat") && !strings.HasPrefix(st, "Detach") {
				live[aws.ToString(i.InstanceId)] = true
			}
		}
	}
	for _, id := range instances {
		inst := id[strings.LastIndex(id, "/")+1:]
		if !strings.HasPrefix(inst, "i-") {
			return fmt.Errorf("%q does not name an EC2 instance", id)
		}
		if !live[inst] {
			continue
		}
		if _, err := e.asg.TerminateInstanceInAutoScalingGroup(ctx, &autoscaling.TerminateInstanceInAutoScalingGroupInput{
			InstanceId: aws.String(inst), ShouldDecrementDesiredCapacity: aws.Bool(true)}); err != nil {
			return fmt.Errorf("instance %s: %w", inst, err)
		}
	}
	return nil
}

// expiry is the one scheduled action a group has from here. Each fleet's
// replaces the last one's; one that has run, or is left on an empty group,
// does nothing.
const expiry = "fluxq-fleet-end"

// Expire schedules, in AWS, the group's size going to zero at a time. It is
// AWS that carries it out, within two minutes of the time by its own word.
func (e *EKS) Expire(ctx context.Context, group string, at time.Time) error {
	name, err := e.scalingGroup(ctx, group)
	if err != nil {
		return err
	}
	_, err = e.asg.PutScheduledUpdateGroupAction(ctx, &autoscaling.PutScheduledUpdateGroupActionInput{
		AutoScalingGroupName: &name, ScheduledActionName: aws.String(expiry),
		StartTime: aws.Time(at.UTC().Truncate(time.Second)), DesiredCapacity: aws.Int32(0)})
	return err
}

// Failures are the group's scaling activities that failed or were
// cancelled, begun at or after since, newest first. An activity is
// AWS's own record of a launch: "Could not launch Spot Instances.
// UnfulfillableCapacity ...", "InsufficientInstanceCapacity ...".
func (e *EKS) Failures(ctx context.Context, group string, since time.Time) ([]Failure, error) {
	name, err := e.scalingGroup(ctx, group)
	if err != nil {
		return nil, err
	}
	out, err := e.asg.DescribeScalingActivities(ctx, &autoscaling.DescribeScalingActivitiesInput{
		AutoScalingGroupName: &name, MaxRecords: aws.Int32(20)})
	if err != nil {
		return nil, err
	}
	var fails []Failure
	for _, a := range out.Activities {
		if a.StatusCode != "Failed" && a.StatusCode != "Cancelled" {
			continue
		}
		if a.StartTime == nil || a.StartTime.Before(since.Truncate(time.Second)) {
			continue
		}
		msg := aws.ToString(a.StatusMessage)
		if msg == "" {
			msg = aws.ToString(a.Description)
		}
		if msg == "" {
			msg = "a scaling activity " + string(a.StatusCode) + " with no reason given"
		}
		fails = append(fails, Failure{ID: aws.ToString(a.ActivityId), Reason: msg})
	}
	return fails, nil
}
