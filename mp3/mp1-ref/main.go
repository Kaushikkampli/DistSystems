package main



import (
	"fmt"
	"os"
	"sync"
	"net"
	"time"
	"math/rand/v2"
	"bufio"
	"encoding/json"
	"strings"
	"strconv"
	"google.golang.org/grpc"
	"math"
	"path/filepath"
)

type MachineInfo struct {
	Id int `json:"id"` 
	Ip string `json:"i"`  
	Port string `json:"p"`
	LocalTime int64`json:"t"`
	Heartbeat int `json:"h"`
	Incarnation int `json:"c"`
	Left bool `json:"l"`
	Suspect bool `json:"s"`
	Version string `json:"v"`
	SuspectIncarnation int `json:"si"`
}


type ConfigInfo struct {
	Introducer string `yaml:"introducer"`
	IntroducerPort string `yaml:"introducer_port"`
	RegularNodePort string `yaml:"regular_node_port"`
	Fanout int `yaml:"fanout"`
	Heartbeat int `yaml:"heartbeat"`
 	Tfail int64 `yaml:"tfail"`
        Tclean int64 `yaml:"tcleanup"`
        Tsuspect int64 `yaml:"tsuspect"`
	Consistency string `yaml:"consistency"`
}

type ValueTimes struct {
	TimestampNum int64
	TimestampPid int32
	Value []byte
	Exists bool
}

type MachineValueTimes struct {
	Value ValueTimes
	IpPort string
}
type LockedFile struct {
	File *os.File
	FLock *sync.Mutex
}

type LockedMembership struct {
	Members map[int]MachineInfo
	Consistency string 
	Read int
	Write int
	MLock *sync.Mutex
}

type Message struct {
	Mtype string
	MyMachine MachineInfo
	Membership LockedMembership
}

type Connection struct  {
	Conn *grpc.ClientConn
	Client RequestTransferClient
}

type LockedConnection struct {
	conns map[string]Connection
	CLock *sync.Mutex
}

type LockedStorage struct {
	FileStorage string
	SLock [10]sync.Mutex
}

type IdInfo struct {
	Id int
	Info MachineInfo 
}





func hashToKey(filename string)(int) {
	sum := 0
	for _, c := range filename {
		sum += int(c - 'a')
	}
	return (int(math.Abs(float64(sum))) % 10)
}

// Purpose: proceses a node once the introducer adds it to the membership
func processNode(conn net.Conn, membershipLatest *LockedMembership, logFile *LockedFile, config ConfigInfo) {
	defer conn.Close()
	var message Message
	err := json.NewDecoder(conn).Decode(&message)
        if err != nil {
                printBadRequest(err)
		return
        }
	if message.Mtype != "join" {
		printInvalidMessage(message.Mtype)
		return
	}
	printLog(logFile, message.MyMachine.Ip, "joined")	
	message.MyMachine.LocalTime = time.Now().Unix()
	membershipLatest.MLock.Lock()
	membershipLatest.Members[message.MyMachine.Id] = message.MyMachine
	membershipLatest.MLock.Unlock()
	broadcast(membershipLatest, config, message.MyMachine.Id, "config")
}


// Purpose: listens for connections and connects nodes to introducer
func hostIntroducer(config ConfigInfo, membershipLatest *LockedMembership, logFile *LockedFile) error {
	listener, err := net.Listen("tcp", ":" + config.IntroducerPort)
	if err != nil {
		fmt.Println("Error in listening for connections", err)
	}
	defer listener.Close()
	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("Failed to accept", err)
			continue
		}
		go processNode(conn, membershipLatest, logFile, config)
	}

	return nil
}

// sends join message to join group under introducer
func joinMembershipGroup(config ConfigInfo, my_info *MachineInfo, machineLock *sync.Mutex) {
	machineLock.Lock()
	machine := *my_info
        machineLock.Unlock()	

	host := net.JoinHostPort(config.Introducer, config.IntroducerPort)

	conn, err := net.Dial("tcp", host)
	if err != nil {
		fmt.Println("Failed to dial TCP", err)
	}
	defer conn.Close()

	message := Message{Mtype: "join", MyMachine: machine}
	data, err := json.Marshal(message)
	data = append(data, '\n')
	_, err = conn.Write(data)
	if err != nil {
		fmt.Println("Failed to send request", err)
	}

}

// Purpose: send gossip process to specific index for update
func sendGossipProcess(membershipLatest *LockedMembership, config ConfigInfo, index int, mtype string) {
	var membershipCurrent *LockedMembership
	membershipLatest.MLock.Lock()
	if _, exists := membershipLatest.Members[index]; !exists {
		membershipLatest.MLock.Unlock()
		return
	}
	membershipCurrent = copyMembership(membershipCurrent, membershipLatest)
	message := Message {Mtype: mtype, Membership: *membershipCurrent}
	membershipLatest.MLock.Unlock()
	ip := message.Membership.Members[index].Ip
	port := message.Membership.Members[index].Port

	address := net.JoinHostPort(ip, port)
	dest, err := net.ResolveUDPAddr("udp", address)
	if err != nil {
		printFailedIpPortJoin(err)
	}
	conn, err := net.DialUDP("udp", nil, dest)
	defer conn.Close()
	if err != nil {
		printFailedAdressResolution(err)
	}
	bytes, err := json.Marshal(message)	
	if err != nil {
		printFailedJsonEncoding(err)
		return
	}

	_, err = conn.Write(bytes)
	if err != nil {
		printRequestSendFailure(err)
	}
}


// Performs gossip to other members in membership list
func Gossip(membershipLatest *LockedMembership, config ConfigInfo, gossip *int, myMachine *MachineInfo, machineLock *sync.Mutex) {
	for {
		if *gossip == 0 {
			return
		}
		machineLock.Lock()
		machine := *myMachine	
		machineLock.Unlock()
		var membershipCurrent *LockedMembership
		membershipLatest.MLock.Lock()
		membershipCurrent = copyMembership(membershipCurrent, membershipLatest)
		membershipLatest.MLock.Unlock()
		length := len(membershipCurrent.Members)
		var ids []int
		for key := range membershipCurrent.Members {
			ids = append(ids, key)
		}
		random_arr := rand.Perm(length)
		if length == 0 {
			time.Sleep(time.Duration(config.Heartbeat) * time.Millisecond)
		}
		for currIndex := 0; currIndex < length; currIndex += config.Fanout {
			for index := currIndex; index < min(length, currIndex + config.Fanout); index++ {
				actualIndex := ids[random_arr[index]]
				if(membershipCurrent.Members[actualIndex].Ip != machine.Ip && membershipCurrent.Members[actualIndex].Left == false) {
					go sendGossipProcess(membershipCurrent, config, actualIndex, "update")					
				}
			}
			time.Sleep(time.Duration(config.Heartbeat) * time.Millisecond)
		}

	}
	
}




// Processes update when recieving a membership list
func processUpdate(byteMessage []byte, membershipLatest *LockedMembership, config ConfigInfo,  myMachine *MachineInfo, logFile *LockedFile, gossip *int, conn *net.UDPConn, machineLock *sync.Mutex, storage *LockedStorage) {
	if(*gossip == 0) {
		conn.Close()
		return
	}
	var message Message
	err := json.Unmarshal(byteMessage, &message)
	if err != nil {
		fmt.Println("Failed to decode udp request")
	}
	membershipLatest.MLock.Lock()
	defer membershipLatest.MLock.Unlock()
	if message.Mtype == "consistency" || message.Mtype == "readwrite"{
		if(message.Mtype == "consistency") {
			membershipLatest.Consistency = message.Membership.Consistency
			pattern := "./storage/key_*"
			for i := range storage.SLock {
			    storage.SLock[i].Lock()
			}
			files, err := filepath.Glob(pattern)
                        if err != nil {
                                fmt.Println("Error in resetting", err)
                        }
                        for _, file := range files {
                                err := os.Remove(file)
                                if (err != nil) {
                                        fmt.Println("Error in removing files", err)
                                }
                        }
			for i := len(storage.SLock) - 1; i >= 0; i-- {
			    storage.SLock[i].Unlock()
			}
			machineLock.Lock()
			printLog(logFile, myMachine.Ip, "changed consistency mode to " + membershipLatest.Consistency)
			machineLock.Unlock()	
		} else {
			membershipLatest.Read = message.Membership.Read
			membershipLatest.Write = message.Membership.Write
			machineLock.Lock()
			printLog(logFile, myMachine.Ip, "changed read/write to " + strconv.Itoa(membershipLatest.Read) + "/" + strconv.Itoa(membershipLatest.Write))
			machineLock.Unlock()
		}
	} else if message.Mtype == "update" {
		cp := mergeMembershipLists(membershipLatest, &message, myMachine, logFile, machineLock)
		membershipLatest.Members = cp.Members
	}

}

// Purpose: performs update for membership list by waiting for messages
// 		and calling function to handle membership combination once recieved
func Update(membershipLatest *LockedMembership, config ConfigInfo, gossip *int, myMachine *MachineInfo, logFile *LockedFile, machineLock *sync.Mutex, lockedStorage *LockedStorage) {	
	address, err := net.ResolveUDPAddr("udp", "0.0.0.0:" + config.RegularNodePort)
	if err != nil {
		fmt.Println("Failed to launch UDP server")
	}
	conn, err := net.ListenUDP("udp", address)
	if err != nil {
		fmt.Println("Failed to start server", err)
	}
	for {
		if(*gossip == 0) {
			conn.Close()
			return
		}

		buffer := make([]byte, 4000)
		n, _, err := conn.ReadFromUDP(buffer)
		if err != nil {
			fmt.Println("Error in obtaining request", err)
			return
		}
		byteMessage := buffer[:n]
		go processUpdate(byteMessage, membershipLatest, config, myMachine, logFile, gossip, conn, machineLock, lockedStorage)
	}
}

// Purpose: acts as a failure detector eliminating processes that have failed
func FailureDetector(membershipLatest *LockedMembership, config ConfigInfo, gossip *int, myMachine *MachineInfo, logFile *LockedFile, machineLock *sync.Mutex, suspects *string) {	
	for {
		if *gossip == 0 {
			return
		}
		machineLock.Lock()
		machine := *myMachine	
		machineLock.Unlock()
		membershipLatest.MLock.Lock()	
		for index, value := range membershipLatest.Members {
			if(value.Ip == machine.Ip) {
				value.LocalTime = time.Now().Unix()
				value.Heartbeat += 1
				membershipLatest.Members[index] = value
				continue				
			}
			if value.Left && time.Now().Unix() - value.LocalTime > config.Tclean + config.Tfail + config.Tsuspect {
				delete(membershipLatest.Members, index)
				printLog(logFile, value.Ip, "cleaned")
			} else if time.Now().Unix() - value.LocalTime > config.Tsuspect  && !value.Suspect {
				printLog(logFile, value.Ip, "is marked down by me")
				value.Suspect = true
				value.SuspectIncarnation = value.Incarnation
				membershipLatest.Members[index] = value
			} else if time.Now().Unix() - value.LocalTime > config.Tsuspect + config.Tfail && !value.Left && value.Suspect{	
				printLog(logFile, value.Ip, "left")
				value.Left = true
				membershipLatest.Members[index] = value
			}
		}
		membershipLatest.MLock.Unlock()	
		time.Sleep(time.Duration(config.Heartbeat) * time.Millisecond)
	}

}

// broadcasts update like read/write or other configurations to all nodes
func broadcast(m_list *LockedMembership, config ConfigInfo, reciever int, reason string) {
	if (reciever == -1) {
		for currIndex := range m_list.Members{
         		go sendGossipProcess(m_list, config, currIndex, reason)                               
        	}
	} else {
         	go sendGossipProcess(m_list, config, reciever, reason)                               
	}
}

// hosts the grpc serveer needed for put/get requests
func hostGrpcServer(config ConfigInfo, server *grpc.Server) {
	listen, err := net.Listen("tcp", ":" + config.RegularNodePort)
	if err != nil  {
		printConnectionFailure(err)
	}
	err = server.Serve(listen)
	if err != nil {
		printRequestFailure(err)
	}
}

// main function that provides client with key operations to perform 
// when given different queries - also sets up introducer for base node
func performGeneralTasks(readLine *bufio.Scanner, config ConfigInfo, logFile *LockedFile, memtable *LockedFile, sstable *LockedFile, nodetype string) {
	var machineLock sync.Mutex
	var membershipLatest LockedMembership
	var suspects string
	versionFile := "storage/version"
	lockedConnection  := LockedConnection{conns:make(map[string]Connection), CLock: &sync.Mutex{},}
	lockedStorage := LockedStorage{FileStorage: "storage"}
	myIp := getMyIp()
	service := RequestTransfer{Storage: &lockedStorage, lockedConnection: &lockedConnection,
	logFile: logFile, myIp: myIp}
	server := grpc.NewServer()
	RegisterRequestTransferServer(server, &service)

	gossip := 1
	var version string 
	_, err := os.Stat(versionFile)
	if err != nil {
		version = strconv.Itoa(rand.N(100000))
		err := os.WriteFile(versionFile, []byte(version), 0644)	
		if err != nil {
			printFileWriteError(err)
		}
	} else {
		versionBytes, err := os.ReadFile(versionFile)	
		version = string(versionBytes)
		if err != nil {
			printFileReadError(err)
		}
	}
	name, err := os.Hostname()
        go hostGrpcServer(config, server)
	if err != nil {
                printHostnameError(err)
        }
        myId, err := strconv.Atoi(name[13:15])
        if err != nil {
                printStoiConversionError(err)
        }
	myId = myId % 10
	myMachine := MachineInfo{Ip: myIp, Id: myId, Port: config.RegularNodePort,Heartbeat: 1, LocalTime: time.Now().Unix(), Version: version}
	membershipLatest = LockedMembership{Members: make(map[int]MachineInfo), MLock: &sync.Mutex{}, Consistency: config.Consistency, Read: 2, Write: 2}
	if nodetype == "introducer" {
		go hostIntroducer(config, &membershipLatest, logFile)
	}
	for {
		response := getQuery(readLine)
		if response == "list_mem_ids" {
			membershipLatest.MLock.Lock()
			var cp []IdInfo
			for id, member := range membershipLatest.Members {
				cp = append(cp, IdInfo{Id: id, Info: member})
        		}
			membershipLatest.MLock.Unlock()
			printMemList(cp)
		} else if response == "list_self" {
			machineLock.Lock()
                        machine := myMachine
                        machineLock.Unlock()
			fmt.Println(getId(machine))
 		} else if response == "join" {
                        gossip = 1
                        joinMembershipGroup(config, &myMachine, &machineLock)
                        go Update(&membershipLatest, config, &gossip, &myMachine, logFile, &machineLock, &lockedStorage)
                        go Gossip(&membershipLatest, config, &gossip, &myMachine, &machineLock)
                        go FailureDetector(&membershipLatest, config, &gossip, &myMachine, logFile, &machineLock, &suspects)		
		} else if response == "leave" {
			gossip = 0
			membershipLatest.MLock.Lock()
			clear(membershipLatest.Members)
			membershipLatest.MLock.Unlock()
			machineLock.Lock()
			ip := myMachine.Ip
			myMachine.Version = strconv.Itoa(int(time.Now().Unix()))
			machineLock.Unlock()
			printLog(logFile, ip, "left")
		} else if strings.HasPrefix(response, "put") {
			split := strings.Fields(response)
			if(len(split) != 3) {
				printInvalidInputError()
			}
			membershipLatest.MLock.Lock()
			var membershipCurrent *LockedMembership
			membershipCurrent = copyMembership(membershipCurrent, &membershipLatest)
			membershipLatest.MLock.Unlock()
			if membershipLatest.Consistency == "strong" {
				value := readMajority(split[1], membershipCurrent, &lockedConnection, false, logFile)
				newVal, err := os.ReadFile(split[2])
				value.Value = newVal
				if err != nil {
					printFileReadError(err)
				}
				currentTime := time.Now().UnixMilli()
				if value.Exists == true && value.TimestampNum >= currentTime {
					value.TimestampNum = value.TimestampNum + 1
				} else {
					value.TimestampNum = currentTime
				}
				machineLock.Lock()
				value.TimestampPid = int32(myMachine.Id) 
                        	machineLock.Unlock()
				writeMajority(split[1], value, membershipCurrent, &lockedConnection, true, logFile)
			} else  {
				data, err := os.ReadFile(split[2])
				if err != nil {
					printFileReadError(err)
				}
				machineLock.Lock()
				id := int32(myMachine.Id) 
                        	machineLock.Unlock()
				value := ValueTimes{Value: data, TimestampNum: time.Now().UnixMilli(), 
						     TimestampPid: id}
				multiWrite(split[1], membershipCurrent.Write, value, membershipCurrent, &lockedConnection, true, logFile)
			}
			fmt.Println("Put command acknowledged")
		} else if strings.HasPrefix(response, "get ") {
			split := strings.Fields(response)
			if(len(split) != 3) {
				printInvalidInputError()
			}
			var value ValueTimes
			membershipLatest.MLock.Lock()
			var membershipCurrent *LockedMembership
			membershipCurrent = copyMembership(membershipCurrent, &membershipLatest)
			membershipLatest.MLock.Unlock()
			if membershipLatest.Consistency == "strong" {
				value = readMajority(split[1] , membershipCurrent, &lockedConnection, true, logFile)
				os.WriteFile(split[2], value.Value, 0644)	
				writeMajority(split[1], value,  membershipCurrent, &lockedConnection, false, logFile)
			} else {
				value = multiRead(split[1], membershipCurrent.Read, membershipCurrent, &lockedConnection, true, logFile)
				os.WriteFile(split[2], value.Value, 0644)	
			}
			machineLock.Lock()
                        mIp := myMachine.Ip
			machineLock.Unlock()
			printLog(logFile, mIp, "Successful getfrom request for " + split[1] + "at version " + "(" + strconv.FormatInt(value.TimestampNum, 10) + ", " + strconv.FormatInt(int64(value.TimestampPid), 10) + ")")
			fmt.Println("Get command acknowledged")
		} else if strings.HasPrefix(response, "ls") {
			split := strings.Fields(response)
			if(len(split) != 2) {
				printInvalidInputError()
				continue
			}
			membershipLatest.MLock.Lock()
			var membershipCurrent *LockedMembership
			membershipCurrent = copyMembership(membershipCurrent, &membershipLatest)
			membershipLatest.MLock.Unlock()
			hash := hashToKey(split[1])
			fmt.Println("Key Id: ", hash)
			printKeyMachines(hash, membershipCurrent)
		} else if response == "liststore"{
			machineLock.Lock()
			myId = myMachine.Id
			machineLock.Unlock()
			fmt.Println("My Machine Id: ", myId)	
			for i := range lockedStorage.SLock {
			    lockedStorage.SLock[i].Lock()
			}
			files, err := os.ReadDir("./storage")
			if err != nil {
				fmt.Println("directory files read error")
			}
			for _,fname := range files {
				if  fname.Name() == "version" {
					continue
				}
				key := decodePath(fname.Name())
				fmt.Println(key, " with id: ", hashToKey(key))
			}
			for i := len(lockedStorage.SLock) - 1; i >= 0; i-- {
    				lockedStorage.SLock[i].Unlock()
			}
		} else if strings.HasPrefix(response, "getfromreplica") {
			split := strings.Fields(response)
			if(len(split) != 4) {
				printInvalidInputError()
				continue
			}
			value, err := getFromMachine(split[1] + ":" + config.RegularNodePort, split[2], &lockedConnection)
			machineLock.Lock()
                        mIp := myMachine.Ip
			machineLock.Unlock()
			if err != nil {
				fmt.Print(err)
				printLog(logFile, mIp, "Failed getfromreplica request")
			} else if value.Exists {
				os.WriteFile(split[3], value.Value, 0644)
				printLog(logFile, mIp, "Successful getfrom request for " + split[1] + "at version " + "(" + strconv.FormatInt(value.TimestampNum, 10) + ", " + strconv.FormatInt(int64(value.TimestampPid), 10) + ")")
			} else {
				printLog(logFile, mIp, "Key " + split[2] + "not found")
			}
		} else if strings.HasPrefix(response, "multiput") {
			split := strings.Fields(response)
			if(len(split) < 3) {
				printInvalidInputError()
				continue
			}
			machines := split[2:]
			for i := 0; i < len(machines); i++ {
				go sendToMachine(machines[i] + ":" + config.RegularNodePort, split[1], ValueTimes{}, &lockedConnection, "exput")
			}
		} else if strings.HasPrefix(response, "consistency_mode ") {
			split := strings.Fields(response)
			if(len(split) != 2) {
				printInvalidInputError()
				continue
			}
			var membershipCurrent *LockedMembership
			membershipLatest.MLock.Lock()
			membershipLatest.Consistency = split[1]
			membershipCurrent = copyMembership(membershipCurrent, &membershipLatest)
			membershipLatest.MLock.Unlock()
			pattern := "./storage/key*"
			for i := range lockedStorage.SLock {
			    lockedStorage.SLock[i].Lock()
			}
			files, err := filepath.Glob(pattern)
			if err != nil {
				fmt.Println("Error in resetting", err)
			}
			for _, file := range files {
				err := os.Remove(file)
				if (err != nil) {
					fmt.Println("Error in removing files", err)
				}
			}
			for i := len(lockedStorage.SLock) - 1; i >= 0; i-- {
			    lockedStorage.SLock[i].Unlock()
			}
			broadcast(membershipCurrent, config, -1, "consistency")
			machineLock.Lock()
                        mIp := myMachine.Ip
			machineLock.Unlock()
			printLog(logFile, mIp, "changed consistency mode to " + split[1])
		} else if strings.HasPrefix(response, "setrw ") {
			split := strings.Fields(response)
			if(len(split) != 3) {
				printInvalidInputError()
				continue
			}
			var membershipCurrent *LockedMembership
			membershipLatest.MLock.Lock()
			membershipLatest.Read, err = strconv.Atoi(split[1])
			if err != nil {
				printStoiConversionError(err)
			}
			membershipLatest.Write, err = strconv.Atoi(split[2])

			if err != nil {
				printStoiConversionError(err)
			}
			membershipCurrent = copyMembership(membershipCurrent, &membershipLatest)
			membershipLatest.MLock.Unlock()	
			broadcast(membershipCurrent, config, -1, "readwrite")
			machineLock.Lock()
                        mIp := myMachine.Ip
			machineLock.Unlock()
			printLog(logFile, mIp, "changed read/write to " + split[1] + "/" + split[2])
		}
			
	}

}




// Purpose: Sets main variables and functions and starts introducer and normal node based on current config
func main() {
	var lockSStable sync.Mutex
	var lockMemtable sync.Mutex
	var lockWrite sync.Mutex
	configs := obtainConfigs()
	name, err := os.Hostname()
	filename := "machine." + name[13:15] + ".log"
	file, err := os.OpenFile(filename, os.O_APPEND | os.O_CREATE | os.O_WRONLY, 0644)
	defer file.Close()
	if(err != nil) {
		printFileCreationError(filename, err)
	}
	
	sstable, err := os.OpenFile("sstable", os.O_APPEND | os.O_CREATE | os.O_WRONLY, 0644)
	defer file.Close()
	if(err != nil) {
		printFileCreationError("sstable", err)
	}
	memtable, err := os.OpenFile(filename, os.O_APPEND | os.O_CREATE | os.O_WRONLY, 0644)
	defer file.Close()
	if(err != nil) {
		printFileCreationError(filename, err)
	}
	if err != nil {
		printHostnameError(err);
	}
	readLine := bufio.NewScanner(os.Stdin)
	lockedLog := LockedFile{File: file, FLock: &lockWrite}
	lockedSStable := LockedFile{File: sstable, FLock: &lockSStable}
	lockedMemtable := LockedFile{File: memtable, FLock: &lockMemtable}
	if name == strings.Split(configs.Introducer, "@")[0] {
		fmt.Println("I am the introducer at " + strconv.Itoa(os.Getpid()) + ".")	
		performGeneralTasks(readLine, configs, &lockedLog, &lockedMemtable, &lockedSStable, "introducer")
	} else {
		fmt.Println("I am a normal node" + strconv.Itoa(os.Getpid())  + ".")
		performGeneralTasks(readLine, configs, &lockedLog, &lockedMemtable, &lockedSStable, "node")	
	}
}
