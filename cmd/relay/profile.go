package main

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
)

// A single strict JSON override keeps acceptance and worker processes on the same profile.
type profile struct {
	RecipientOutstanding, RecipientEvents, RecipientBytes                                                                   int
	ProjectLeases, RecipientLeases, EndpointLeases, RecoveryLeases                                                          int
	CaptureBytes                                                                                                            int
	Slots, Attempts, Ingress, Envelope, AttemptMS, DialMS, TLSMS, HeadersMS, LeaseMS, WriteMS, BaseMS, CapMS, AgeMS, PollMS int
	ProjectOutstanding, ProjectEvents, ProjectBytes, InstanceOutstanding, InstanceEvents, InstanceBytes                     int
}

func loadProfile() (profile, error) {
	p := profile{
		Slots: 4, Attempts: 16, Ingress: 128 << 10, Envelope: 64 << 10,
		AttemptMS: 10000, DialMS: 2000, TLSMS: 3000, HeadersMS: 5000, LeaseMS: 30000, WriteMS: 5000,
		BaseMS: 5000, CapMS: 3600000, AgeMS: 86400000, PollMS: 250,
		RecipientOutstanding: 500, RecipientEvents: 5000, RecipientBytes: 32 << 20,
		ProjectLeases: 8, RecipientLeases: 3, EndpointLeases: 2, RecoveryLeases: 1,
		ProjectOutstanding: 1000, ProjectEvents: 10000, ProjectBytes: 64 << 20,
		InstanceOutstanding: 5000, InstanceEvents: 50000, InstanceBytes: 256 << 20,
	}
	dec := json.NewDecoder(strings.NewReader(setting("RELAY_PROFILE", "{}")))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil || dec.Decode(new(any)) != io.EOF {
		return p, errors.New("invalid RELAY_PROFILE")
	}
	for _, v := range []int{p.RecipientOutstanding, p.RecipientEvents, p.RecipientBytes, p.ProjectLeases, p.RecipientLeases, p.EndpointLeases, p.RecoveryLeases, p.Slots, p.Attempts, p.Ingress, p.Envelope, p.AttemptMS, p.DialMS, p.TLSMS, p.HeadersMS, p.LeaseMS, p.WriteMS, p.BaseMS, p.CapMS, p.AgeMS, p.PollMS, p.ProjectOutstanding, p.ProjectEvents, p.ProjectBytes, p.InstanceOutstanding, p.InstanceEvents, p.InstanceBytes} {
		if v < 1 || v > 1<<30 {
			return p, errors.New("profile values must be positive and bounded")
		}
	}
	if p.CaptureBytes < 0 || p.CaptureBytes > 1024 || p.WriteMS > 5000 || p.PollMS > 10000 || p.AttemptMS > 60000 || p.Slots > 64 || p.Attempts > 100 || p.Envelope > p.Ingress || p.Ingress > 128<<10 || p.Envelope > 64<<10 || max(p.DialMS, p.TLSMS, p.HeadersMS) > p.AttemptMS || p.LeaseMS <= p.AttemptMS+p.WriteMS || p.BaseMS > p.CapMS || p.ProjectOutstanding > p.InstanceOutstanding || p.ProjectEvents > p.InstanceEvents || p.ProjectBytes > p.InstanceBytes {
		return p, errors.New("inconsistent RELAY_PROFILE limits")
	}
	return p, nil
}
