package main

import (
	"time"
)

var heartBeat int = 0

func startGossipTicker(stop chan struct{}) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if localNodeState == NodeJoined || localNodeState == NodeLeaving {
				sendGossipMessages()
			}
		}
	}
}

func heartbeatTicker(stop chan struct{}) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			selfNodeMu.Lock()
			if selfNode != nil && localNodeState == NodeJoined {
				heartBeat++
				syncAddOrUpdateMemberInMembershipMap(Member{
					Node:      *selfNode,
					HeartBeat: heartBeat,
					Status:    Alive,
				})
			}
			selfNodeMu.Unlock()
		}
	}
}

func cleanUpLeftMembers() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		<-ticker.C
		syncCleanExpiredLeftMembers(time.Now())
	}
}
