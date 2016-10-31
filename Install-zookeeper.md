This is a quick guide to running Apache ZooKeeper on OS X. Basic knowledge of getting around in the terminal is assumed. Hope it’s helpful!

##[Download](http://mirrors.advancedhosters.com/apache/zookeeper/zookeeper-3.4.6/) Apache ZooKeeper

Release bundles are available at the ZooKeeper downloads page.

Unpack the Bundle

The following will install ZooKeeper at ~/opt/zookeeper but you can install it anywhere you want.

###Create directory if it doesn’t exist:

```
$ mkdir ~/opt

```
###Extract the archive to target directory:

```
$ tar xf zookeeper-3.4.6.tar.gz -C ~/opt
```

###Create a soft-link for convenience:

```
$ ln -s ~/opt/zookeeper-3.4.6 ~/opt/zookeeper
```

###Copy Sample Configuration File

This is the two minute drill, but find more details in the ZooKeeper documentation under configuration options.

```
$ cd ~/opt/zookeeper
$ cp conf/zoo_sample.cfg conf/zoo.cfg
```

###Start ZooKeeper

Go to where you installed ZooKeeper:

```
$ cd ~/opt/zookeeper
```

###Run without server administration script arguments to see available options:

```
$ bin/zkServer.sh
JMX enabled by default
Using config: /opt/zookeeper/bin/../conf/zoo.cfg
Usage: bin/zkServer.sh {start|start-foreground|stop|restart|status|upgrade|print-cmd}
```

###Start ZooKeeper:

```
$ bin/zkServer.sh start
```

###Check ZooKeeper is Running Correctly

Telnet to the ZooKeeper port and issue one of ZooKeeper’s four letter words, you should see similar output:

```
$ telnet localhost 2181
Trying 127.0.0.1...
Connected to localhost.
Escape character is '^]'.
stat
Zookeeper version: 3.4.6-1392090, built on 09/30/2012 17:52 GMT
Clients:
/127.0.0.1:55837[0](queued=0,recved=1,sent=0)

Latency min/avg/max: 0/0/736
Received: 25982
Sent: 26053
Connections: 1
Outstanding: 0
Zxid: 0x19dd
Mode: standalone
Node count: 13
Connection closed by foreign host.
```

###Explore ZooKeeper using the Command Line Client

Run the command line client to explore the nodes and data in ZooKeeper:

```
$ cd ~/opt/zookeeper
$ bin/zkCli.sh -server localhost:2181
```
Below we issue a series of commands to create a sample ZooKeeper node, set some JSON as its value, and then delete it:

```
[zk: localhost:2181(CONNECTED) 12] ls /i/am/in
Node does not exist: /i/am/in
[zk: localhost:2181(CONNECTED) 6] create /my-node {}
Created /my-node
[zk: localhost:2181(CONNECTED) 7] ls /
[my-node]
[zk: localhost:2181(CONNECTED) 8] get /my-node
{}
cZxid = 0x19e6
ctime = Sat Feb 23 10:53:05 PST 2013
mZxid = 0x19e6
mtime = Sat Feb 23 10:53:05 PST 2013
pZxid = 0x19e6
cversion = 0
dataVersion = 0
aclVersion = 0
ephemeralOwner = 0x0
dataLength = 2
numChildren = 0
[zk: localhost:2181(CONNECTED) 9] set /my-node {"key":"value"}
cZxid = 0x19e6
ctime = Sat Feb 23 10:53:05 PST 2013
mZxid = 0x19e7
mtime = Sat Feb 23 10:53:34 PST 2013
pZxid = 0x19e6
cversion = 0
dataVersion = 1
aclVersion = 0
ephemeralOwner = 0x0
dataLength = 15
numChildren = 0
[zk: localhost:2181(CONNECTED) 10] get /my-node
{"key":"value"}
cZxid = 0x19e6
ctime = Sat Feb 23 10:53:05 PST 2013
mZxid = 0x19e7
mtime = Sat Feb 23 10:53:34 PST 2013
pZxid = 0x19e6
cversion = 0
dataVersion = 1
aclVersion = 0
ephemeralOwner = 0x0
dataLength = 15
numChildren = 0
[zk: localhost:2181(CONNECTED) 11] delete /my-node
[zk: localhost:2181(CONNECTED) 7] ls /
[]
[zk: localhost:2181(CONNECTED) 13] help
ZooKeeper -server host:port cmd args
connect host:port
get path [watch]
ls path [watch]
set path data [version]
rmr path
delquota [-n|-b] path
quit
printwatches on|off
create [-s] [-e] path data acl
stat path [watch]
close
ls2 path [watch]
history
listquota path
setAcl path acl
getAcl path
sync path
redo cmdno
addauth scheme auth
delete path [version]
setquota -n|-b val path
```

credit to [ypai](https://blog.kompany.org/2013/02/23/setting-up-apache-zookeeper-on-os-x-in-five-minutes-or-less/)