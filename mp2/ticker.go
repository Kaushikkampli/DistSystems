package main

import (
	"log"
	"time"
)

const (
	T_fail    = 2 * time.Second
	T_cleanup = 3 * time.Second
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
				syncAddOrUpdateMemberInMembershipMap(
					Member{
						Node:      *selfNode,
						HeartBeat: heartBeat,
						Status:    Alive,
					},
				)
			}
			selfNodeMu.Unlock()
		}
	}
}

func cleanUpLeftMembers() {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		<-ticker.C
		for _, member := range syncRetriveMembers() {
			if (member.Status == Left || member.Status == Failed) && !member.TTL.IsZero() && time.Now().After(member.TTL) {
				syncDeleteMemberFromMembershipMap(getMembershipKey(member))
				selfNodeMu.Lock()
				if selfNode != nil && member.IP == selfNode.IP && member.Port == selfNode.Port {
					localNodeState = NodeLeft
					heartBeat = 0
					resetMembershipMap()
				}
				selfNodeMu.Unlock()
			}
		}
	}
}

func failureDetectionTicker(stop chan struct{}) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if localNodeState != NodeJoined {
				continue
			}
			for _, member := range syncRetriveMembers() {
				selfNodeMu.Lock()
				isSelf := selfNode != nil && member.IP == selfNode.IP && member.Port == selfNode.Port
				selfNodeMu.Unlock()
				if isSelf {
					continue
				}

				if member.Status == Alive && !member.lastKnownHeartbeat.IsZero() && time.Since(member.lastKnownHeartbeat) > T_fail {
					log.Printf("[FAILURE_DETECTED] Detected failure of <%s, %s, %d>\n", member.IP, member.Port, member.Version)
					syncMarkMemberAsFailed(member)
				}
			}
		}
	}
}
