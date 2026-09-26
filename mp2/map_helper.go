package main

import (
	"fmt"
	"sync"
)

var membershipMu sync.Mutex

func getMembershipKey(member Member) string {
	return fmt.Sprintf("%s:%s:%v", member.IP, member.Port, member.Version)
}

func syncUpdateMembershipMap(member Member) {
	membershipMu.Lock()
	defer membershipMu.Unlock()

	key := getMembershipKey(member)
	if _, exists := MembershipMap[key]; exists {
		MembershipMap[key] = member
	}
}

func syncAddMemberToMembershipMap(member Member) {
	membershipMu.Lock()
	defer membershipMu.Unlock()

	key := getMembershipKey(member)
	MembershipMap[key] = member
}

func syncAddOrUpdateMemberInMembershipMap(member Member) {
	membershipMu.Lock()
	defer membershipMu.Unlock()

	key := getMembershipKey(member)
	existingMember, exists := MembershipMap[key]
	if exists {
		// Update existing member's heartbeat and version
		if member.HeartBeat > existingMember.HeartBeat {
			existingMember.HeartBeat = member.HeartBeat
			existingMember.Status = member.Status
		}
		MembershipMap[key] = existingMember
	} else {
		// Add new member to the membership map
		MembershipMap[key] = member
	}
}

func syncDeleteMemberFromMembershipMap(key string) {
	membershipMu.Lock()
	defer membershipMu.Unlock()
	delete(MembershipMap, key)
}
