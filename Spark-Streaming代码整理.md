# Spark Streaming代码

## StreamingContext

* StreamingContextState: Initialized, Started, Stoped
* 提供了各种创建DStream的方法 
* addStreamingListener
* validate: 调用graph.validate
* start: 调用sparkcontext.setcallsite 有什么用？

## JobScheduler

调度job到Spark上运行。
* 通过jobScheduler来stop。
* jobExecutor: threadpool
* 处理jobStart, jobCompletion的时间
* 性质和taskScheduler一样
* submitJobSet: 把一个jobSet放在线程池中去执行， 有graph来生成jobSet
* JobHandler这里的一个withValue的技巧没怎么看懂

## JobGenerator

从Dstream生成job，以及做清除checkpointdata等维护工作（也是通过job?不是）

它和JobScheduler一样，就是一个Actor，在接收了消息之后做相应的动作。

* 调用graph.generatejobs来生成job，所以主要的功能都是在graph中完成。
* 不太明白为什么通过消息，而不是直接调用，比如clearMetadata
* 调用jobScheduler.allocateBlocksToBatch，也就是说jobScheduler的工作在于划分batch
* 谁来和jobScheduler通信，调用它生成job？应该是一个调度job的（jobscheduler?好像没有啊），它这里有一个定时器。

## ReceiverTracker

管理receiver的执行。

是一对一吗？（一个receiver对应一个tracker?)，不是，一个streamid对应一个receiver

* receivedblocktracker，完成和block相关的功能
*  通过event bus发布进展
*  receiverlauncher:  负责开始所有的receiver

## ReceiverSupervisor

负责管理receiver，同时提供处理receiver数据的接口。

实现：

1. 两种blockhandler, 基于write ahead和基于block manager。
2. 负责和receiver tracker交互，通过akka
3. 通过block generator来负责处理数据，pushblock的时候通过调用blockhandler来实现。



## ContextWaiter

用于做barrier和协调。

## StreamingSource

## DStreamGraph

* 主要是inputStream, outputStream之间的关系图。

* inputDstream和普通的Dstream有什么区别
* setGraph
* generateJobs: 根据outputStream来generate jobs

## DStream

一系列同样类型的RDD，不断地生成新的RDD，有新的数据进来就在新的窗口生成新的RDD。主要的属性：

* 依赖的DStream
* 时间间隔
* 用于生成RDD的函数
* rememberDuration: 记住多少个RDD
* 

* initialize
* remember
* validate

* register的时候在graph中注册为outputstream，只有outputstream才能生成job

* getOrCompute，从已有的rdd获取，或者计算
* compute函数由每一个不同的rdd自己实现
* 不同rdd实现generateJob函数

领会一下ForEachDStream

1. compute的结果为什么是None？
2. generateJob会生成一个Job，这个job跑了之后会有什么效果？就是输出功能。注意此时是共享闭包，后一个RDD可以使用前一个RDD修改到的数据。


## 整理思路

1. 调用streamingcontext.start的时候，dstreaminggraph已经创建好。
2. foreach的时候会注册成为outputstream。
3. executor运行的类是receiversupervisor，
4. jobgenerator的两个工作，先通过receiverTracker去生成相应的block，然后生成job去生成blockrdd。