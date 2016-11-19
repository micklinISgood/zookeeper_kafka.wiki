`aws ec2 run-instances --image-id ami-7172b611 --count 1 --instance-type m3.medium --key-name mickaws --security-group-ids sg-fe872287
`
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