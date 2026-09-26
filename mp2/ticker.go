package main

import (
	"time"
)

var heartBeat int = 0

func startGossipTicker() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		<-ticker.C
		sendGossipMessages()
	}
}
func heartBeatTicker() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		<-ticker.C
		heartBeat++

		if selfNode != nil {
			syncUpdateMembershipMap(Member{*selfNode, heartBeat, Alive})
		}
	}
}
