package main

import (
	"fmt"
	"sync"
	"time"
)

var membershipMu sync.Mutex
var leftTombstones = make(map[string]time.Time)

const leftRetention = 15 * time.Second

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

func syncAddOrUpdateMemberInMembershipMap(member Member) {
	membershipMu.Lock()
	defer membershipMu.Unlock()

	key := getMembershipKey(member)
	now := time.Now()
	if expiry, exists := leftTombstones[key]; exists && now.Before(expiry) && member.Status != Left {
		return
	}
	if member.Status == Left {
		if member.LeftUntil.IsZero() {
			member.LeftUntil = now.Add(leftRetention)
		}
		leftTombstones[key] = member.LeftUntil
	}

	existingMember, exists := MembershipMap[key]
	if !exists {
		// Add new member to the membership map
		MembershipMap[key] = member
		return
	}

	if member.Status == Left {
		existingMember.Status = Left
		if member.HeartBeat > existingMember.HeartBeat {
			existingMember.HeartBeat = member.HeartBeat
		}
		if member.LeftUntil.After(existingMember.LeftUntil) {
			existingMember.LeftUntil = member.LeftUntil
		}
		MembershipMap[key] = existingMember
		return
	}

	if existingMember.Status == Left {
		return
	}
	if member.HeartBeat > existingMember.HeartBeat {
		existingMember.HeartBeat = member.HeartBeat
		MembershipMap[key] = existingMember
	}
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
		existingMember.LeftUntil = time.Now().Add(leftRetention)
		leftTombstones[key] = existingMember.LeftUntil
		MembershipMap[key] = existingMember
	}
}

func syncCleanExpiredLeftMembers(now time.Time) {
	membershipMu.Lock()
	defer membershipMu.Unlock()

	for key, expiry := range leftTombstones {
		if now.Before(expiry) {
			continue
		}
		delete(leftTombstones, key)
		delete(MembershipMap, key)
	}
}
