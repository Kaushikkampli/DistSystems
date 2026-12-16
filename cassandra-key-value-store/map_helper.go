package main

import (
	"fmt"
	"sync"
	"time"
)

var membershipMu sync.Mutex

func syncRetriveMembers() []Member {
	membershipMu.Lock()
	defer membershipMu.Unlock()

	members := make([]Member, 0, len(MembershipMap))
	for _, member := range MembershipMap {
		members = append(members, member)
	}
	return members
}

func getMembershipKey(member Member) string {
	return fmt.Sprintf("%s:%s:%v", member.IP, member.Port, member.Version)
}

func syncAddMemberToMembershipMap(member Member) {
	membershipMu.Lock()
	defer membershipMu.Unlock()

	key := getMembershipKey(member)
	MembershipMap[key] = member
}

func syncAddOrUpdateMemberInMembershipMap(member Member) bool {
	membershipMu.Lock()
	defer membershipMu.Unlock()

	key := getMembershipKey(member)
	existingMember, exists := MembershipMap[key]
	if exists {
		// 1. Higher incarnation always wins
		if member.Incarnation > existingMember.Incarnation {
			overRideMemberToFrom(&existingMember, member)
			MembershipMap[key] = existingMember
		} else if member.Incarnation == existingMember.Incarnation {
			// 2. Routine heartbeat progression
			if member.HeartBeat > existingMember.HeartBeat {
				overRideMemberToFrom(&existingMember, member)
				MembershipMap[key] = existingMember
			} else if member.HeartBeat == existingMember.HeartBeat {
				// 3. Suspect, Failed, or Left overrides Alive at same heartbeat count
				if existingMember.Status == Alive && (member.Status == Suspect || member.Status == Failed || member.Status == Left) {
					overRideMemberToFrom(&existingMember, member)
					MembershipMap[key] = existingMember
				}
			}
		}
	} else {
		// Add new member to the membership map
		if (member.Status == Left || member.Status == Failed) && !member.TTL.IsZero() && time.Now().After(member.TTL) {
			return false
		}
		member.lastKnownHeartbeat = time.Now()
		MembershipMap[key] = member
		return true
	}
	return false
}

func overRideMemberToFrom(existingMember *Member, member Member) {
	existingMember.HeartBeat = member.HeartBeat
	existingMember.Status = member.Status
	existingMember.Incarnation = member.Incarnation
	existingMember.TTL = member.TTL
	existingMember.lastKnownHeartbeat = time.Now()
}

func syncDeleteMemberFromMembershipMap(key string) {
	membershipMu.Lock()
	defer membershipMu.Unlock()
	delete(MembershipMap, key)
}

func syncLeaveMemberFromMembershipMap(member Member) {
	membershipMu.Lock()
	defer membershipMu.Unlock()

	key := getMembershipKey(member)
	existingMember, exists := MembershipMap[key]
	if exists {
		existingMember.Status = Left
		existingMember.HeartBeat = member.HeartBeat
		existingMember.TTL = member.TTL
		MembershipMap[key] = existingMember
	}
}

func resetMembershipMap() {
	membershipMu.Lock()
	defer membershipMu.Unlock()
	MembershipMap = make(map[string]Member)
}

func syncMarkMemberAsFailed(member Member) {
	membershipMu.Lock()
	defer membershipMu.Unlock()

	key := getMembershipKey(member)
	existingMember, exists := MembershipMap[key]
	if exists && (existingMember.Status == Alive || existingMember.Status == Suspect) {
		existingMember.Status = Failed
		existingMember.TTL = time.Now().Add(T_cleanup)
		MembershipMap[key] = existingMember
	}
}

func syncMarkMemberAsSuspect(member Member) {
	membershipMu.Lock()
	defer membershipMu.Unlock()

	key := getMembershipKey(member)
	existingMember, exists := MembershipMap[key]
	if exists && existingMember.Status == Alive {
		existingMember.Status = Suspect
		existingMember.TTL = time.Now().Add(T_fail)
		MembershipMap[key] = existingMember
	}
}
