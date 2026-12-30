package main

import (
	"fmt"
	"math"
	"time"
)

// PhaseSpec 描述开放式固定到达轨迹的一个阶段。
type PhaseSpec struct {
	Name     string
	RPS      int
	Duration time.Duration
}

// formalPhases 是 E1 正式实验固定到达轨迹：预热、正常、持续过载、突发、恢复。
var formalPhases = []PhaseSpec{
	{Name: "warmup", RPS: 100, Duration: 5 * time.Second},
	{Name: "normal", RPS: 100, Duration: 10 * time.Second},
	{Name: "overload", RPS: 300, Duration: 15 * time.Second},
	{Name: "burst", RPS: 600, Duration: 5 * time.Second},
	{Name: "recovery", RPS: 100, Duration: 10 * time.Second},
}

// PlannedRequest 是按绝对计划时间排序的单个请求到达事件。
type PlannedRequest struct {
	Index      int
	Phase      string
	PhaseIndex int
	At         time.Duration // 相对调度起点的计划发送偏移
}

// PhaseWindow 描述单个阶段的计划时间窗口与计划请求数。
type PhaseWindow struct {
	Name     string
	RPS      int
	Duration time.Duration
	Start    time.Duration
	End      time.Duration
	Planned  int
}

func scalePhases(base []PhaseSpec, scale float64) ([]PhaseSpec, error) {
	if scale <= 0 || math.IsNaN(scale) || math.IsInf(scale, 0) {
		return nil, fmt.Errorf("duration scale must be positive finite number")
	}
	out := make([]PhaseSpec, 0, len(base))
	for _, p := range base {
		d := time.Duration(math.Round(float64(p.Duration) * scale))
		if d <= 0 {
			return nil, fmt.Errorf("phase %s duration must be positive after scaling", p.Name)
		}
		if count := int(math.Round(float64(p.RPS) * d.Seconds())); count <= 0 {
			return nil, fmt.Errorf("phase %s has zero planned requests after scaling", p.Name)
		}
		out = append(out, PhaseSpec{Name: p.Name, RPS: p.RPS, Duration: d})
	}
	return out, nil
}

// buildSchedule 生成固定开放式到达时间表；阶段切换与每个请求发送时间均由绝对偏移计算。
func buildSchedule(phases []PhaseSpec) ([]PlannedRequest, []PhaseWindow, time.Duration, error) {
	plans := make([]PlannedRequest, 0)
	windows := make([]PhaseWindow, 0, len(phases))
	offset := time.Duration(0)
	index := 0
	for pi, p := range phases {
		if p.Name == "" || p.RPS <= 0 || p.Duration <= 0 {
			return nil, nil, 0, fmt.Errorf("invalid phase spec: %+v", p)
		}
		count := int(math.Round(float64(p.RPS) * p.Duration.Seconds()))
		if count <= 0 {
			return nil, nil, 0, fmt.Errorf("phase %s has no planned requests", p.Name)
		}
		for i := 0; i < count; i++ {
			at := offset + time.Duration(int64(i)*int64(time.Second)/int64(p.RPS))
			if at >= offset+p.Duration {
				return nil, nil, 0, fmt.Errorf("phase %s request %d scheduled outside phase window", p.Name, i)
			}
			plans = append(plans, PlannedRequest{Index: index, Phase: p.Name, PhaseIndex: pi, At: at})
			index++
		}
		windows = append(windows, PhaseWindow{
			Name: p.Name, RPS: p.RPS, Duration: p.Duration,
			Start: offset, End: offset + p.Duration, Planned: count,
		})
		offset += p.Duration
	}
	return plans, windows, offset, nil
}

func phaseWindowAt(windows []PhaseWindow, offset time.Duration) string {
	for _, w := range windows {
		if offset >= w.Start && offset < w.End {
			return w.Name
		}
	}
	return "drain"
}
