## 角色

参考petuum的设计，目前Parameter Server需要存在这几种角色:

1. Client: 运行在Task端，负责缓存参数和Oplog，以及从Server获取参数。
2. Server: 负责保存参数，接收client的请求，返回参数或对参数进行更新。
3. NameNode Server: 负责Client和Server之间的协调，目前想到的功能有:

    * 一开始client和server通过namenode server发现对方。
    * 如果client或者server挂掉，在调度之后从namenode server获取信息以及注册信息

Namenode server可以作为一个Actor运行在driver端。


## 消息的类型(默认走akka，特殊说明走netty)：

### Client -> Server

RowRequest(table_id, row_id, clock)

SendOpLog(isclock, dataBytes): 走netty

### Server -> Client

RowRequestReply(client_id, table_id, row_id, clock, dataBytes): 这个消息应该走netty

ServerLogAck(clock)

### Client -> NameNode

GetServerInfo()

### NameNode -> Client

ServerInfo(Array[host, port]): 走netty或akka待定

### Server -> NameNode

RegisterServer
TableCreated(table_id)

### NameNode -> Server

RegisteredServer
CreateTable(table_id, table_config)


## 交互：

### 初始化

一开始调用PSContext.start(), 启动namenode，启动server，
server向namenode注册，namenode记录server的host，port信息。
server有一个vector clock，记录每一个client的clock信息。

调用`PSContext.createTable(table_id, table_config)`创建table，
首先namenode给server发送createtable，server新建一个servertable,
返回给namenode。

在`runWithPS`开始时，在每一个task开始执行前，初始化client，
client向namenode获取server的信息，然后维护在本地。
同时，为每一个table创建一个clienttable.

### 获取参数

当task调用`clientTable.get(row_id)`(或者multiget)，
clientTable首先去cacheStorage里面去查找相应的行，
如果找到，而且满足SSP条件，则直接返回。否则先给server发送
RowRequest，然后阻塞等待server返回，在server返回row之后，
把oplog应用于row，然后返回。

server在收到row request时, 会检查request的clock是否太超前，
如果是，则等待其它的client都已经到达这个clock时再发送row回去(见后面clock)。
否则，直接返回row。

### 更新参数

更新参数先写入oplog，同时写入cacheStorage里相应的row。
等到clock的时候，把oplog发送给server。

### clock

clock的时候，给server发送oplog，同时清空oplog。
server在收到oplog信息时，把oplog的改动应用到相应的row。
然后检查是否会造成vectorclock的最小clock增加，
如果是，有一些row request能够被满足，发送相应的row request(和上面的获取参数对应)。

## 目前还没考虑到的地方

### 任务结束时的清理

在任务结束时，如何告知对方自己已经结束。

### table的创建

类似petuum的方式，在调用`rdd.runWithPS`之前，通过

### (table_id, row_id)应该对应于哪一个server

在petuum中，是直接对row_id取模，我们也可以先这样做，不用维护一个map.

### client_id

目前client_id对应于partition_id, 在server创建的时候知道有多少个partition，
