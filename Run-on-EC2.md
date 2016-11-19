`aws ec2 run-instances --image-id ami-7172b611 --count 1 --instance-type r3.xlarge --key-name mickaws --security-group-ids sg-fe872287
`

`
nohup bin/zookeeper-server-start.sh config/zookeeper.properties &
`

`
nohup bin/kafka-server-start.sh config/server.properties &
`