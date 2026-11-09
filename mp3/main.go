package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Port           string `yaml:"port"`
	IntroducerPort string `yaml:"introducer_port"`
	RPCPort        string `yaml:"rpc_port"`
	Nodes          []struct {
		Hostname string `yaml:"hostname"`
		Logfile  string `yaml:"logfile"`
	} `yaml:"nodes"`
	Replicas    int `yaml:"replicas"`
	ReadQuorum  int `yaml:"read_quorum"`
	WriteQuorum int `yaml:"write_quorum"`
}

func initLogger(hostname string) {
	logFileName := "machine.log"
	Replicas = 3
	ReadQuorum = 2
	WriteQuorum = 2

	data, err := os.ReadFile("base_config.yaml")
	if err != nil {
		return
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err == nil {
		if cfg.Port != "" {
			UDPPort = cfg.Port
		}
		if cfg.IntroducerPort != "" {
			IntroducerPort = cfg.IntroducerPort
		}
		if cfg.RPCPort != "" {
			RPCStorePort = cfg.RPCPort
		}
		for _, node := range cfg.Nodes {
			if node.Hostname == hostname || strings.HasPrefix(node.Hostname, hostname) {
				logFileName = node.Logfile
				break
			}
		}
	}

	Replicas = cfg.Replicas
	if cfg.ReadQuorum > 0 {
		ReadQuorum = cfg.ReadQuorum
	}
	WriteQuorum = cfg.WriteQuorum

	logDir := "mp1-ref"
	_ = os.MkdirAll(logDir, 0755)
	logPath := filepath.Join(logDir, logFileName)

	file, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666)
	if err != nil {
		fmt.Printf("Error opening log file: %v\n", err)
		os.Exit(1)
	}

	log.SetOutput(io.MultiWriter(os.Stdout, file))
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)
	log.Printf("Logging initialized to %s\n", logPath)
}

func main() {

	hostname, err := os.Hostname()
	if err != nil {
		fmt.Printf("Error getting hostname: %v\n", err)
		os.Exit(1)
	}

	initLogger(hostname)
	if err := ensureStorage(); err != nil {
		log.Fatalf("Error initializing storage: %v", err)
	}
	if err := loadKeyStoreFromLog(); err != nil {
		log.Fatalf("Error loading key store: %v", err)
	}

	cliTCPPort := flag.String("cli-tcp-port", IntroducerPort, "client TCP port")
	UDPPort := flag.String("gossip-udp-port", UDPPort, "gossip UDP port")
	RPCStorePort := flag.String("rpc-store-port", RPCStorePort, "RPC store port")
	introducerIP := flag.String("introducer-ip", hostname, "introducer IP address")

	flag.Parse()

	fmt.Printf("gossip UDP port: %s\n", *UDPPort)
	fmt.Printf("introducer IP: %s\n", *introducerIP)
	fmt.Printf("client TCP port: %s\n", *cliTCPPort)
	fmt.Printf("RPC store port: %s\n", *RPCStorePort)

	go initGossipServer(UDPPort)

	if *introducerIP == hostname {
		selfNode = &Node{
			IP:        hostname,
			Port:      *UDPPort,
			StorePort: *RPCStorePort,
			Version:   time.Now().Unix(),
		}
		localNodeState = NodeJoined
		syncAddMemberToMembershipMap(Member{Node: *selfNode, HeartBeat: heartBeat, Status: Alive})
		go initIntroducerServer(cliTCPPort)
	}

	go startGossipTicker(gossipStop)
	go heartbeatTicker(heartbeatStop)
	go failureDetectionTicker(failureDetectionStop)
	go cleanUpLeftMembers()

	rebuildDHTRing()
	go startRPCServer(*RPCStorePort)

	startCLIServer(introducerIP, &hostname, RPCStorePort, UDPPort)
}
