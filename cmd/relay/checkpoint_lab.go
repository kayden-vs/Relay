//go:build failurelab

package main

import (
	"os"
	"os/signal"
	"syscall"
)

func checkpoint(name string) {
	if os.Getenv("RELAY_CHECKPOINT") == name {
		os.Stderr.WriteString("checkpoint " + name + "\n")
		os.Unsetenv("RELAY_CHECKPOINT")
		resumed := make(chan os.Signal, 1)
		signal.Notify(resumed, syscall.SIGCONT)
		defer signal.Stop(resumed)
		syscall.Kill(os.Getpid(), syscall.SIGSTOP)
		<-resumed
	}
}

var schedulerMode = setting("RELAY_LAB_SCHEDULER", "fair")
