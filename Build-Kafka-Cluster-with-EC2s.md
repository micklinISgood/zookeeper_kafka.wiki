### Security group configuration
![network](https://github.com/micklinISgood/zookeeper_kafka/blob/master/img/set_security_group.png)
### Run Two EC2 instances on AWS
replace "mickaws" to your key name and "sg-bfe8b7c6" to your security-group 

Update: t2.small is enough to run kafka
```java
aws ec2 run-instances --image-id ami-7172b611 --count 1 --instance-type t2.small --key-name mickaws --security-group-ids sg-bfe8b7c6
```
![ec2](https://github.com/micklinISgood/zookeeper_kafka/blob/master/img/ec2_m3.png)


### Download & Install kafka to both EC2
[Download](https://www.apache.org/dyn/closer.cgi?path=/kafka/0.10.1.0/kafka_2.11-0.10.1.0.tgz)

```java
wget http://apache.claz.org/kafka/0.10.1.0/kafka_2.11-0.10.1.0.tgz 
tar -xzf kafka_2.11-0.10.1.0.tgz
cd kafka_2.11-0.10.1.0
nohup bin/zookeeper-server-start.sh config/zookeeper.properties &
nohup bin/kafka-server-start.sh config/server.properties &
```
### Setup topic in producer(ip @ 54.186.106.59 in this example)
```java
bin/kafka-topics.sh --zookeeper localhost:2181 --create --topic test --partitions 1 --replication-factor 1
```
### Setup consumer(ip @ 54.149.159.113 in this example)
```java
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test --from-beginning
```
![con](https://github.com/micklinISgood/zookeeper_kafka/blob/master/img/consumer.png)
#### Handle multiple consumers
Step 8 - Change the configs for the data nodes
We need to update the data node configs to be able to talk with the Zookeeper node. In the terminal go to (use Vim or what ever text editor you like to fight over which is better).
Alter the following lines in both the data nodes:
```java
nano config/server.properties
broker.id=0
zookeeper.connect=localhost:2181
```
The broker.id is a unique integer, so if both of our data nodes are set to 0 we are going to have a bad time, change one of them to 1.
With zookeeper.connect you should change this from localhost to the ip address of the zookeeper node
[Credit to edbaker](http://edbaker.weebly.com/blog/installing-kafka-on-amazons-ec2)

### Send message from producer(ip @ 54.186.106.59 in this example)
```java
bin/kafka-console-producer.sh --broker-list <data_node_ip1>:9092,<data_node_ip2>:9092 --topic test
```
![pro](https://github.com/micklinISgood/zookeeper_kafka/blob/master/img/producer.png)

### Consumer received(ip @ 54.149.159.113) 
![end](https://github.com/micklinISgood/zookeeper_kafka/blob/master/img/consumer_end.png)


### Operate instances if no use
```java
aws ec2 start-instances --instance-ids i-3778e4a3 i-8779e513
aws ec2 stop-instances --instance-ids i-3778e4a3 i-8779e513
aws ec2 describe-instances --filters "Name=instance-id,Values=i-3778e4a3"
aws ec2 describe-instances --filters "Name=instance-id,Values=i-8779e513"

aws ec2 reboot-instances --instance-ids i-8e5fdf1b i-b95bdb2c
aws ec2 terminate-instances --instance-ids i-217ee2b5
```