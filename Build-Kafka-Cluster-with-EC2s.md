### Create Two EC2 instances on AWS
replace "mickaws" to your key name and "sg-fe872287" to your security-group 
```java
aws ec2 run-instances --image-id ami-7172b611 --count 1 --instance-type m3.medium --key-name mickaws --security-group-ids sg-fe872287
```
![ec2](https://github.com/micklinISgood/zookeeper_kafka/blob/master/img/ec2_m3.png)

### ADD security group to both of them
![network](https://github.com/micklinISgood/zookeeper_kafka/blob/master/img/set_security_group.png)
```java
aws ec2 reboot-instances --instance-ids i-8e5fdf1b i-b95bdb2c
```
Note: you can also configure the security group first and apply them while running instances.

### Download & Install kafka to both EC2
[Download](https://www.apache.org/dyn/closer.cgi?path=/kafka/0.10.1.0/kafka_2.11-0.10.1.0.tgz)

```java
wget http://apache.claz.org/kafka/0.10.1.0/kafka_2.11-0.10.1.0.tgz 
tar -xzf kafka_2.11-0.10.1.0.tgz
cd kafka_2.11-0.10.1.0
nohup bin/zookeeper-server-start.sh config/zookeeper.properties &
nohup bin/kafka-server-start.sh config/server.properties &
```

### Setup consumer(ip @ 54.149.159.113 in this example)
```java
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test --from-beginning
```
![con](https://github.com/micklinISgood/zookeeper_kafka/blob/master/img/consumer.png)
### Setup producer(ip @ 54.186.106.59 in this example)
```java
bin/kafka-topics.sh --zookeeper localhost:2181 --create --topic test --partitions 1 --replication-factor 1
bin/kafka-console-producer.sh --broker-list <data_node_ip1>:9092,<data_node_ip2>:9092 --topic test
```
![pro](https://github.com/micklinISgood/zookeeper_kafka/blob/master/img/producer.png)

### Consumer received(ip @ 54.149.159.113) 
![end](https://github.com/micklinISgood/zookeeper_kafka/blob/master/img/consumer_end.png)


### Stop instances if no use
```java
aws ec2 stop-instances --instance-ids i-8e5fdf1b i-b95bdb2c
```