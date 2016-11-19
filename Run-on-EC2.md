`aws ec2 run-instances --image-id ami-7172b611 --count 1 --instance-type m3.medium --key-name mickaws --security-group-ids sg-fe872287
`
`
aws ec2 modify-instance-attribute --instance-id i-12345 --groups sg-12345 sg-67890
`
```java
aws ec2 reboot-instances --instance-ids i-8e5fdf1b i-b95bdb2c
```

[Download](https://www.apache.org/dyn/closer.cgi?path=/kafka/0.10.1.0/kafka_2.11-0.10.1.0.tgz)

`
wget http://apache.claz.org/kafka/0.10.1.0/kafka_2.11-0.10.1.0.tgz 
`

`
tar -xzf kafka_2.11-0.10.1.0.tgz
`

`
nohup bin/zookeeper-server-start.sh config/zookeeper.properties &
`

`
nohup bin/kafka-server-start.sh config/server.properties &

`
`
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test --from-beginning
`
`
bin/kafka-topics.sh --zookeeper localhost:2181 --create --topic test --partitions 1 --replication-factor 1
`


`
bin/kafka-console-producer.sh --broker-list <data_node_ip1>:9092,<data_node_ip2>:9092 --topic test
`


Stop instances if no use
```java
aws ec2 stop-instances --instance-ids i-8e5fdf1b i-b95bdb2c
```