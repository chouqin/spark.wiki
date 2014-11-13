# 概述

GraphX是一个新的（alpha版本）用于并行图计算的Spark API。
在更高的层次上，GraphX扩展了Spark的RDD，引入了弹性分布式属性图
（Resilient Distributed Property Graph）：一种顶点和边都具有属性的有向多重图。
为了支持图计算，GraphX提供了一系列的基础运算符，
（比如`subgraph`, `joinVertices`和`mapReduceTriplets`）和一个优化过的Pregel API变体。
同时，为了简化图分析任务，
GraphX包含了一系列图算法（如PageRank）和构建器方法，
并且在未来会不断进行扩充。

**GraphX 现在是一个alpha模块，尽管我们尽量减少API的改动，
一些API仍然可能在将来的版本中发生改变。**

## 并行图计算背景介绍

从社交网络到语言建模，图数据的规模和重要性都在不断增长，
推动了很多*图并行*系统的发展（比如[Giraph](http://giraph.apache.org)和
[GraphLab](http://graphlab.org)）。
通过限制能够表达的计算类型，并引入新的划分和分布图的技术，
这些系统能够有效的执行图计算算法，
比通用的*数据并行*系统快几个数量级。

![数据并行 VS 图并行](http://spark.apache.org/docs/latest/img/data_parallel_vs_graph_parallel.png)

然而，这些限制在给系统带来实质性性能增长的同时，也会导致难以表达典型图分析流水线中很多重要的阶段：
比如构建图，修改图的结构或者跨越多个图的计算。
而且，如何看待数据取决于我们的目的，
同样的原始数据可能把它看成不同的表或者图（具有不同的视图）。

![表和图](http://spark.apache.org/docs/latest/img/tables_and_graphs.png)

因此，为了利用不同视图的特性来简易和高效地表达计算，
能够在相同物理数据上切换图视图和表视图就很有必要。
然而，现有的分析流水线必须把图并行系统和数据并行系统组合使用，
导致大量的数据移动和冗余，编程模型的复杂度也很高。

![图分析流水线](http://spark.apache.org/docs/latest/img/graph_analytics_pipeline.png)

GraphX的目标就是统一图并行和数据并行计算到同一个系统中，并提供单一的可组合的API。
GraphX的API使用户不需要移动和复制数据，就能够把数据同时看作图或集合（RDD）。
通过吸收目前图并行系统的最新成果，GraphX能够优化图运算的执行。

## GraphX代替Spark Bagel API

在GraphX发布之前，Spark中的图计算使用的是Bagel模块（一个Pregel的实现）。
相比Bagel，Graphx提供了一个更加丰富的属性图API（Pregel编程模型的改进版本），
并通过系统优化来提升性能和减少内存开销。
虽然我们计划最终废弃Bagel，
但是会继续支持[Bagel API](http://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.bagel.package)和
[Bagel编程指南](http://spark.apache.org/docs/latest/bagel-programming-guide.html)。
然而，我们鼓励Bagel用户尝试新的GraphX API，
并报告导致从Bagel迁移到GraphX变得复杂的问题。

## 从0.9.1迁移

Spark 1.0中的GraphX相对于Spark 0.9.1 包含了一个面向用户的接口改变，
`EdgeRDD`现在会保存邻接顶点的属性来构成三元组，
因此它新增了一个类型参数。
类型为`Graph[VD, ED]`的图的边集的类型为`EdgeRDD[ED, VD]`而不是`EdgeRDD[ED]`。

# 开始使用GraphX


要开始使用GraphX，首先需要import Spark和GraphX到你的项目，如下所示：

```scala
import org.apache.spark._
import org.apache.spark.graphx._
// 为了运行一些例子我们还需要import RDD
import org.apache.spark.rdd.RDD
```

如果不是使用Spark Shell的话，你需要一个`SparkContext`。
需要了解更多关于开始使用Spark的信息，
请参考[开始使用Spark指南](http://spark.apache.org/docs/latest/quick-start.html)。

# 属性图
<a name="property_graph"></a>

属性图是一种边和顶点上可以附加用户定义对象的有向多重图。
有向多重图是指多条平行的边有可能共享同样的源顶点和目的顶点的有向图。
能够允许两个顶点之间包含多条平行边简化了一些特殊场景的建模，
比如同样的顶点之间可能有多种关系（例如既是同事，又是朋友）。
每一个顶点以一个全局唯一的64位long(`VertexID`)作为id，
GraphX没有给顶点的id强加任何有序性限制。
相似的，边有相应的源顶点和目的顶点id。

属性图有两个类型参数，顶点属性类型（`VD`）和边属性类型（`ED`），
它们分别代表了关联到顶点和边上的对象的类型。

> 当顶点或边的属性类型是简单的原生数据类型（比如int, double等）时，
> GraphX优化了它们的内部表示，通过存储为专门的数组来减少内存占用。

在一些情况下可能需要让同一个图的顶点的具有不同的属性类型，
这可以通过继承来实现。
比如建模一个包含用户（user）和商品（product）的二分图可以按照如下方式来实现：

```scala
class VertexProperty()
case class UserProperty(val name: String) extends VertexProperty
case class ProductProperty(val name: String, val price: Double) extends VertexProperty

// 于是，图可以具有如下的类型：
var graph: Graph[VertexProperty, String] = null
```

和RDD一样，属性图是不可变的、分布式的和容错的。
改变图的属性值或者结构是通过新建转换之后的结果图来实现的。
注意到原来图的主要部分（没有改变的结构，属性和索引）在新的图中得到复用，
减少了这个固有功能数据结构的开销。
通过使用一系列启发式顶点分割方法来把这个图划分到各个executor
（Spark中完成计算的基本单元）上去存储执行。
和RDD一样，图的任何一个分片（partition）都能够在发生错误以后在另外一台机器上重新生成。

逻辑上，属性图对应了一对带有类型的集合（RDD），它们编码了每一个顶点和边的属性。
因此，Graph类包含了用来访问图的边和顶点的成员：

```scala
class Graph[VD, ED] {
  val vertices: VertexRDD[VD]
  val edges: EdgeRDD[ED, VD]
}
```

类`VertexRDD[VD]`和类`EdgeRDD[ED, VD]`分别扩展了`RDD[(VertexID, VD)]`和`RDD[Edge[ED]]`，
并进行了一些优化。
围绕着图计算，
`VertexRDD[VD]`和`EdgeRDD[ED, VD]`提供了更多的功能，同时能够利用到内部的优化。
我们将在[节点和边RDD](#vertex_and_edge_rdds)一节更详细的讨论`VertexRDD`和`EdgeRDD`，
现在可以简单地把它们当成`RDD[(VertexID, VD)]`和`RDD[Edge[ED]]`。

### 属性图示例

假设我们想要构建这样一个属性图，它包含了GraphX项目的多个合作人员。
顶点的属性包含用户名和职业，边的属性通过一个字符串来表示合作人员之间的关系。

![属性图示例](http://spark.apache.org/docs/latest/img/property_graph.png)

这个图将具有如下的类型签名：

```scala
val userGraph: Graph[(String, String), String]
```

有很多从原始文件、RDD、甚至是人工生成器来构建图的方法，
这些将会在[图的构建器](#graph_builders)一节详细讨论。
或许最通用的方法是使用Graph伴生对象，比如下面的代码从一系列的RDD来构建一个图：

```scala
// 假设SparkContext已经被构建好
val sc: SparkContext
// 创建节点RDD
val users: RDD[(VertexId, (String, String))] =
  sc.parallelize(Array((3L, ("rxin", "student")), (7L, ("jgonzal", "postdoc")),
                       (5L, ("franklin", "prof")), (2L, ("istoica", "prof"))))
// 创建边RDD
val relationships: RDD[Edge[String]] =
  sc.parallelize(Array(Edge(3L, 7L, "collab"),    Edge(5L, 3L, "advisor"),
                       Edge(2L, 5L, "colleague"), Edge(5L, 7L, "pi")))
// 定义一个默认的用户，当关系涉及的用户缺失时使用这个默认值
val defaultUser = ("John Doe", "Missing")
// 构建初始图
val graph = Graph(users, relationships, defaultUser)
```

在上面的例子中，我们使用到了`Edge`这个case类，
Edge具有一个`srcId`和一个`dstId`，对应源顶点和目的顶点的id。
同时`Edge`类还有一个`attr`成员保存边的属性。

[Edge]: api/scala/index.html#org.apache.spark.graphx.Edge

我们能够通过`graph.vertices`和`graph.edges`成员从一个图中分解出相应的顶点视图和边视图。

```scala
val graph: Graph[(String, String), String] // 上面构建的图
// 统计所有postdoc用户的数量
graph.vertices.filter { case (id, (name, pos)) => pos == "postdoc" }.count
// 同时统计src > dst的边的个数
graph.edges.filter(e => e.srcId > e.dstId).count
```

> 注意`graph.vertices`返回`VertexRDD[(String, String)]`，
> 它扩展了`RDD[(VertexID, (String, String))]`，我们通过scala的`case`表达式来分解元组。
> 另一方面，`graph.edges`返回`EdgeRDD`，它包含`Edge[String]`对象，
> 我们也可以使用下面的`case`类构建器：
> ```scala
graph.edges.filter { case Edge(src, dst, prop) => src > dst }.count
```

属性图除了具有顶点视图和边视图之外，还提供了三元组（triplet）视图，
triplet视图在逻辑上join顶点属性和边属性，生成`RDD[EdgeTriplet[VD, ED]]`，
后者是由`EdgeTriplet`实例组成的集合。
这个*join*可以通过下面的SQL表达式来表示：

```sql
SELECT src.id, dst.id, src.attr, e.attr, dst.attr
FROM edges AS e LEFT JOIN vertices AS src, vertices AS dst
ON e.srcId = src.Id AND e.dstId = dst.Id
```

或者用图表示为：

![边的三元组](http://spark.apache.org/docs/latest/img/triplet.png)

`EdgeTriplet`类扩展了`Edge`类，添加了`srcAttr`和`dstAttr`成员分别表示源顶点和目的顶点的属性。
我们可以通过一个图的triplet视图来生成表示用户之间关系的字符串集合：

```scala
val graph: Graph[(String, String), String] // 上面构建的图
// 使用triplet视图来生成事实的RDD
val facts: RDD[String] =
  graph.triplets.map(triplet =>
    triplet.srcAttr._1 + " is the " + triplet.attr + " of " + triplet.dstAttr._1)
facts.collect.foreach(println(_))
```

# 图的运算符

就像`RDD`有像`map`，`filter`，`reduceByKey`这样的基本运算一样，
属性图也有一系列的基本运算符，这些运算符接受用户自定义函数，
然后生成另一个包含了转换之后属性或结构的图。
经过优化实现的核心运算符定义在`Graph`类中，
`GraphOps`类则定义了一些额外的简化编程的运算符，它们由核心运算符组合而成。
借助Scala的隐式转换特性，
定义在`GraphOps`中的运算符能够自动地作为`Graph`的成员使用。
例如，我们可以通过下面的方式计算每一个顶点的入度（定义在`GraphOps`中）:


```scala
val graph: Graph[(String, String), String]
// 使用隐式的GraphOps.inDegrees运算
val inDegrees: VertexRDD[Int] = graph.inDegrees
```

区分核心运算符和`GraphOps`的原因在于将来可以支持不同的图的表示。
每一种图的表示必须提供核心运算符的实现，同时可以重用很多定义在`GraphOps`中的有用的运算符。

### 运算符的总结列表

下面是定义在`Graph`和`GraphOps`中运算符的一个快速总结。方便起见，把它们都当做`Graph`的成员。
注意一些函数被简化了（比如移除了默认参数和类型约束），一些更高级的功能也被移除了，
因此，请查阅API文档得到官方的运算列表。

```scala
/** 属性图的功能总结 */
class Graph[VD, ED] {
  // 图的信息 ===================================================================
  val numEdges: Long
  val numVertices: Long
  val inDegrees: VertexRDD[Int]
  val outDegrees: VertexRDD[Int]
  val degrees: VertexRDD[Int]
  // 图的视图 =============================================================
  val vertices: VertexRDD[VD]
  val edges: EdgeRDD[ED, VD]
  val triplets: RDD[EdgeTriplet[VD, ED]]
  // cache图的函数 ==================================================================
  def persist(newLevel: StorageLevel = StorageLevel.MEMORY_ONLY): Graph[VD, ED]
  def cache(): Graph[VD, ED]
  def unpersistVertices(blocking: Boolean = true): Graph[VD, ED]
  // 改变图的partition的启发式方法 ============================================================
  def partitionBy(partitionStrategy: PartitionStrategy): Graph[VD, ED]
  // 改变节点和边的属性 ==========================================================
  def mapVertices[VD2](map: (VertexID, VD) => VD2): Graph[VD2, ED]
  def mapEdges[ED2](map: Edge[ED] => ED2): Graph[VD, ED2]
  def mapEdges[ED2](map: (PartitionID, Iterator[Edge[ED]]) => Iterator[ED2]): Graph[VD, ED2]
  def mapTriplets[ED2](map: EdgeTriplet[VD, ED] => ED2): Graph[VD, ED2]
  def mapTriplets[ED2](map: (PartitionID, Iterator[EdgeTriplet[VD, ED]]) => Iterator[ED2])
    : Graph[VD, ED2]
  // 改变图的结构 ====================================================================
  def reverse: Graph[VD, ED]
  def subgraph(
      epred: EdgeTriplet[VD,ED] => Boolean = (x => true),
      vpred: (VertexID, VD) => Boolean = ((v, d) => true))
    : Graph[VD, ED]
  def mask[VD2, ED2](other: Graph[VD2, ED2]): Graph[VD, ED]
  def groupEdges(merge: (ED, ED) => ED): Graph[VD, ED]
  // Join其他的RDD和当前的图 ======================================================================
  def joinVertices[U](table: RDD[(VertexID, U)])(mapFunc: (VertexID, VD, U) => VD): Graph[VD, ED]
  def outerJoinVertices[U, VD2](other: RDD[(VertexID, U)])
      (mapFunc: (VertexID, VD, Option[U]) => VD2)
    : Graph[VD2, ED]
  // 关于邻接triplet的信息 =================================================
  def collectNeighborIds(edgeDirection: EdgeDirection): VertexRDD[Array[VertexID]]
  def collectNeighbors(edgeDirection: EdgeDirection): VertexRDD[Array[(VertexID, VD)]]
  def mapReduceTriplets[A: ClassTag](
      mapFunc: EdgeTriplet[VD, ED] => Iterator[(VertexID, A)],
      reduceFunc: (A, A) => A,
      activeSetOpt: Option[(VertexRDD[_], EdgeDirection)] = None)
    : VertexRDD[A]
  // 迭代图并行计算 ==========================================================
  def pregel[A](initialMsg: A, maxIterations: Int, activeDirection: EdgeDirection)(
      vprog: (VertexID, VD, A) => VD,
      sendMsg: EdgeTriplet[VD, ED] => Iterator[(VertexID,A)],
      mergeMsg: (A, A) => A)
    : Graph[VD, ED]
  // 基本图算法 ========================================================================
  def pageRank(tol: Double, resetProb: Double = 0.15): Graph[Double, Double]
  def connectedComponents(): Graph[VertexID, ED]
  def triangleCount(): Graph[Int, ED]
  def stronglyConnectedComponents(numIter: Int): Graph[VertexID, ED]
}
```


## 属性运算符

和RDD `map`运算符非常类似，
属性图也有下面的运算符：

```scala
class Graph[VD, ED] {
  def mapVertices[VD2](map: (VertexId, VD) => VD2): Graph[VD2, ED]
  def mapEdges[ED2](map: Edge[ED] => ED2): Graph[VD, ED2]
  def mapTriplets[ED2](map: EdgeTriplet[VD, ED] => ED2): Graph[VD, ED2]
}
```

这些运算符都生成一个新的图，在这个新图中顶点或边的属性被用户定义的`map`函数修改。

> 注意，在上述所有的情况下图的结构都没有发生改变，
> 这是这些运算符的关键特点。
> 它允许生成的图使用原来图的结构索引，
> 下面的两个代码段在逻辑上是等价的，
> 但是第一个没有保存图的结构索引，因此不能从GraphX的系统优化中受益：
>```scala
val newVertices = graph.vertices.map { case (id, attr) => (id, mapUdf(id, attr)) }
val newGraph = Graph(newVertices, graph.edges)
```
> 使用`mapVertices`来保持索引：
>```scala
val newGraph = graph.mapVertices((id, attr) => mapUdf(id, attr))
```

这些运算符通常被用于为特定计算来初始化图，或者用于过滤掉不必要的属性值。
比如，给定一个出度作为顶点属性的图（我们接下来会讲如何构建这样的图），
我们可以这样来初始化用于PageRank的图:

```scala
// 给定一个顶点属性是它的出度的图
val inputGraph: Graph[Int, String] =
  graph.outerJoinVertices(graph.outDegrees)((vid, _, degOpt) => degOpt.getOrElse(0))
// 构建一个图，在这个图中每一条边包含权重，
// 每一个顶点值是初始的PageRank
val outputGraph: Graph[Double, Double] =
  inputGraph.mapTriplets(triplet => 1.0 / triplet.srcAttr).mapVertices((id, _) => 1.0)
```

## Structural Operators
## 结构性运算符
<a name="structural_operators"></a>

现在GraphX仅支持少量经常被使用的结构性运算符，
我们预期会在未来提供更多的支持。
下面是基本的结构性运算符列表：

```scala
class Graph[VD, ED] {
  def reverse: Graph[VD, ED]
  def subgraph(epred: EdgeTriplet[VD,ED] => Boolean,
               vpred: (VertexId, VD) => Boolean): Graph[VD, ED]
  def mask[VD2, ED2](other: Graph[VD2, ED2]): Graph[VD, ED]
  def groupEdges(merge: (ED, ED) => ED): Graph[VD,ED]
}
```

`reverse`运算符返回一个新的图， 这个图相对于原图所有边的方向都做了反转。
这个操作有时会非常有用，比如在计算反向PageRank时。
由于反向运算既没有更改顶点或者边的属性值，也没有改变边的条数，
它可以实现地非常高效，不会产生数据的移动和冗余。

`subgraph`运算符接收判断边和顶点的谓词，
然后生成一个新的图，这个图只包含满足谓词的顶点，
以及满足谓词*且邻接顶点满足谓词*的边。
`subgraph`运算符常被用来限制图只包含感兴趣顶点和边，或者用来移除损坏的链接。
比如，在下面的代码中，我们移除损坏的链接：


```scala
// 生成顶点RDD
val users: RDD[(VertexId, (String, String))] =
  sc.parallelize(Array((3L, ("rxin", "student")), (7L, ("jgonzal", "postdoc")),
                       (5L, ("franklin", "prof")), (2L, ("istoica", "prof")),
                       (4L, ("peter", "student"))))
// 生成边的RDD
val relationships: RDD[Edge[String]] =
  sc.parallelize(Array(Edge(3L, 7L, "collab"),    Edge(5L, 3L, "advisor"),
                       Edge(2L, 5L, "colleague"), Edge(5L, 7L, "pi"),
                       Edge(4L, 0L, "student"),   Edge(5L, 0L, "colleague")))
// 定义一个默认的用户，当有关系的用户缺失时使用这个默认值
val defaultUser = ("John Doe", "Missing")
// 构建初始的图
val graph = Graph(users, relationships, defaultUser)
// 注意到用户0（没有任何信息）链接到用户4（peter）和用户5（franklin）
graph.triplets.map(
    triplet => triplet.srcAttr._1 + " is the " + triplet.attr + " of " + triplet.dstAttr._1
  ).collect.foreach(println(_))
// 移除缺失的顶点以及和它们相关联的边
val validGraph = graph.subgraph(vpred = (id, attr) => attr._2 != "Missing")
// validGraph不会包含用户4和5到用户0的边
validGraph.vertices.collect.foreach(println(_))
validGraph.triplets.map(
    triplet => triplet.srcAttr._1 + " is the " + triplet.attr + " of " + triplet.dstAttr._1
  ).collect.foreach(println(_))
```

> 注意到上面只提供了节点的谓词，
> `subgraph`在如果节点或者边的谓词没有提供的情况下，
> 默认把谓词当成`true`。

`mask`运算符同样用于构建一个子图，在这个子图中只包含输入图中同样出现的顶点和边。
这个运算符可以和`subgraph`一起使用来根据另一个相关图的属性来限制一个图。
比如，我们可以在一个包含缺失顶点的图上计算连通分量，
然后限制结果图中只包含有效子图的顶点和边。


```scala
// 计算连通分量
val ccGraph = graph.connectedComponents() // No longer contains missing field
// 删除缺失顶点以及和它们关联的边
val validGraph = graph.subgraph(vpred = (id, attr) => attr._2 != "Missing")
// 限制结果只包含有效子图的顶点和边
val validCCGraph = ccGraph.mask(validGraph)
```

`groupEdges`运算把平行边（同一对顶点之间的冗余边）合并起来。
在很多数值应用中，平行边可以被*累加*（权值合并）到一条边从而减小图的尺寸。

## Join 运算符
<a name="join_operators"></a>

在很多情况下，我们需要把外部集合（RDD）的数据和图join起来。
比如，我们可能有外部的用户属性，需要把这些属性合并到已经存在的图里；
或者我们想要从一个图中把顶点属性拉取到另外一个图中。
这些任务能够通过*join*运算符实现。下面我们列出了主要的join运算符：

```scala
class Graph[VD, ED] {
  def joinVertices[U](table: RDD[(VertexId, U)])(map: (VertexId, VD, U) => VD)
    : Graph[VD, ED]
  def outerJoinVertices[U, VD2](table: RDD[(VertexId, U)])(map: (VertexId, VD, Option[U]) => VD2)
    : Graph[VD2, ED]
}
```

`joinVertices`运算符把顶点和输入的RDD join起来，并返回一个新的图，
这个图的顶点属性值是通过在join之后的顶点上调用用户定义的`map`函数来得到的。
在RDD中没有匹配值的顶点会保留它原来的值。

> 注意到对于一个给定的顶点，如果RDD中包含多个值那么只有一个会被用到。
> 因此，建议对输入的RDD先使用下面的方法进行一个去重的操作，
> 这个操作同时会对结果进行一次*预索引*，能够实质性地提升接下来join的速度：
> ```scala
val nonUniqueCosts: RDD[(VertexID, Double)]
val uniqueCosts: VertexRDD[Double] =
  graph.vertices.aggregateUsingIndex(nonUnique, (a,b) => a + b)
val joinedGraph = graph.joinVertices(uniqueCosts)(
  (id, oldCost, extraCost) => oldCost + extraCost)
```

更加通用的`outerJoinVertices`和`joinVertices`非常相似，
不同处在于用户定义的`map`函数会被应用到所有的顶点，并且能够改变顶点属性的类型。
由于并不是所有的顶点都会在输入的RDD中有一个匹配值，
`map`函数接收的参数类型为`Option`。
比如我们在构建一个用于计算PageRank的图时，可以将顶点的属性值初始化为它们的`outDegree`。

```scala
val outDegrees: VertexRDD[Int] = graph.outDegrees
val degreeGraph = graph.outerJoinVertices(outDegrees) { (id, oldAttr, outDegOpt) =>
  outDegOpt match {
    case Some(outDeg) => outDeg
    case None => 0 // 没有outDegree表示outDegree为0
  }
}
```

> 你可能会发现多参数列表（比如`f(a)(b)`）的柯里化函数模式在上述的例子中被使用。
> 尽管我们可以等价地把`f(a)(b)`写作`f(a, b)`，
> 但这意味着对于`b`的类型推导和`a`无关。
> 这样的结果是，用户需要给自定义函数提供类型标记：
> ```scala
val joinedGraph = graph.joinVertices(uniqueCosts,
  (id: VertexID, oldCost: Double, extraCost: Double) => oldCost + extraCost)
```


## 邻居聚合

图计算的一个关键部分是为每一个顶点聚合所有邻居的信息。
比如我们可能需要知道每一个用户的粉丝数目或者每一个用户粉丝的平均年龄。
许多迭代的图算法（比如PageRank，最短路径，连通分量）
会不断地重复计算邻居顶点属性的聚合值（比如当前的PageRank值，到源节点的最短路径，最小可达节点id）。

### Map Reduce Triplets (mapReduceTriplets)
<a name="mrTriplets"></a>

在GraphX中，核心的（高度优化的）聚合原语是`mapReduceTriplets`运算符：

```
class Graph[VD, ED] {
  def mapReduceTriplets[A](
      map: EdgeTriplet[VD, ED] => Iterator[(VertexId, A)],
      reduce: (A, A) => A)
    : VertexRDD[A]
}
```

`mapReduceTriplets`运算符接受用户定义的`map`函数，它被应用到每一个triplet来生成*消息*，
消息可以以triplet关联的两个顶点中的任何一个或两个为目标。
为了简化预聚合优化的实现，我们现在只支持消息以triplet的源顶点或目的顶点为目标。
用户定义的`reduce`函数把发送给每一个顶点的消息合并起来。
`mapReduceTriplets`运算返回一个`VertexRDD[A]`，
它包含了每一个顶点聚合之后的消息（类型为`A`）。
没有接收到消息的顶点不会包含在返回的`VertexRDD`中。

> 注意到`mapReduceTriplets`接受一个可选的`activeSet`参数（上面没有写出，请查看API文档中的细节），
> 它限制了`map`阶段只应用到和提供的`activeSet`相关联的边:
> ```scala
  activeSetOpt: Option[(VertexRDD[_], EdgeDirection)] = None
```
> `EdgeDirection`指出和节点集合关联的那条边会被包含到`map`阶段。
> 如果`EdgeDirection`是`In`，那么`map`函数只会被应用到目的节点在`activeSet`中的边。
> 如果`EdgeDirection`是`Out`，那么`map`函数只会被应用到源节点在`activeSet`中的边。
> 如果`EdgeDirection`是`Either`，那么`map`函数只会被应用到源节点或目的节点在`activeSet`中的边。
> 如果`EdgeDirection`是`Both`，那么`map`函数只会被应用到源节点和目的节点都在`activeSet`中的边。
> 限制运算只在和部分节点相关的triplet上执行对于增量迭代计算很有必要，
> 它是在GraphX上实现Pregel的关键部分。

在下面的例子中，
我们使用`mapReduceTriplets`运算符来计算，对于每一个用户，
比他年长的粉丝的平均年龄。

```scala
// 引入随机生成图的库
import org.apache.spark.graphx.util.GraphGenerators
// 创建一个"age"作为顶点属性的图。为了简洁起见，这里使用一个随机图。
val graph: Graph[Double, Int] =
  GraphGenerators.logNormalGraph(sc, numVertices = 100).mapVertices( (id, _) => id.toDouble )
// 计算年长的粉丝的数目以及它们的总年龄
val olderFollowers: VertexRDD[(Int, Double)] = graph.mapReduceTriplets[(Int, Double)](
  triplet => { // Map 函数
    if (triplet.srcAttr > triplet.dstAttr) {
      // 把计数和年龄发给目的顶点
      Iterator((triplet.dstId, (1, triplet.srcAttr)))
    } else {
      // 对于这种triplet不发送消息
      Iterator.empty
    }
  },
  // 把计数和年龄加起来
  (a, b) => (a._1 + b._1, a._2 + b._2) // Reduce 函数
)
// 用总年龄除以数目得到平均年龄
val avgAgeOfOlderFollowers: VertexRDD[Double] =
  olderFollowers.mapValues( (id, value) => value match { case (count, totalAge) => totalAge / count } )
// 展示结果
avgAgeOfOlderFollowers.collect.foreach(println(_))
```

> 注意到当消息（和消息的总和）的大小是一个常数时（floats和加法，而不是list和链接），
> `mapReduceTriplets`表现得最优。
> 更准确的说，`mapReduceTriplets`的结果在理想情况下应该相对于节点的度是次线性的（sub-linear）。

### 计算度信息

一个通用的聚合任务是计算每一个顶点的度：每一个顶点邻接边的条数。
在有向图的情况下需要知道出度、入度和总度数。
`GraphOps`类包含了一系列计算顶点度的运算符。
比如，在下面我们计算最大的出度、入度和总度数：

```scala
// 定义一个计算最高的度的reduce函数
def max(a: (VertexId, Int), b: (VertexId, Int)): (VertexId, Int) = {
  if (a._2 > b._2) a else b
}
// 计算最高度
val maxInDegree: (VertexId, Int)  = graph.inDegrees.reduce(max)
val maxOutDegree: (VertexId, Int) = graph.outDegrees.reduce(max)
val maxDegrees: (VertexId, Int)   = graph.degrees.reduce(max)
```

### 收集邻居

有时通过为每一个顶点收集其邻居顶点及它们的属性来表示计算可能更容易。
这可以通过使用`collectNeighborIds`和`collectNeighbors`运算符来很容易地实现。


```scala
class GraphOps[VD, ED] {
  def collectNeighborIds(edgeDirection: EdgeDirection): VertexRDD[Array[VertexId]]
  def collectNeighbors(edgeDirection: EdgeDirection): VertexRDD[ Array[(VertexId, VD)] ]
}
```

> 注意到这些运算可能会有很大的开销因为它们复制了信息而且需要大量的通信。
> 尽可能地直接使用`mapReduceTriplets`来表达同样的计算。

## Caching 和 Uncaching

在Spark中，RDD默认不持久化到内存。
如果它们需要被重复多次使用时，就必须显式的进行缓存来避免重复计算
（参见[Spark编程指南](http://spark.apache.org/docs/latest/programming-guide.html#rdd-persistence)）。
在GraphX中的Graph也是按照同样的机制来处理。
**当一个Graph被重复使用时，确保它一开始调用了`Graph.cache()`。**

在迭代计算中，*uncaching*对于获取最佳的性能也很有必要。
在默认情况下，缓存的RDD和Graph会一直保存在内存中，
直到内存空间紧张时强制按照LRU策略进行换出。
对于迭代计算，之前迭代的中间结果很快会填满缓存。
尽管它们最终会被换出，将不必要的数据保存在内存中会降低垃圾回收的速度。
当中间结果不需要时立刻uncache将会更为高效。
这涉及到在每一轮迭代时物化Graph和RDD，uncache所有其它的数据集，
并在后续的迭代中只使用物化的数据集。
然而，由于Graph都是由多个RDD组合而成，正确的进行unpersist较为困难。
**对于迭代计算，我们推荐使用Pregel API，它能够正确的unpersist中间结果。**

# Pregel API
<a name="pregel"></a>

图是一种固有的递归数据结构，因为顶点的属性依赖于它们邻居顶点的属性，
而它们邻居顶点的属性又进一步依赖于*邻居顶点的邻居顶点*的属性。
因此，很多重要的图算法迭代地重复计算每一个顶点的属性值，直到满足一个固定点条件。
为了表达这些迭代算法，一系列的图并行编程抽象被提出。
GraphX提供了一个类似于Pregel的运算符，它是广泛使用的Pregel和Graphlab编程抽象的一个融合产物。

在高层次上，GraphX中的Pregel运算符是一种基于BSP（Bulk Synchronous Parallel）的消息通信编程抽象，
*受限于图的拓扑结构*。
Pregel运算符执行一系列的超步（super-step），在每一个超步中，顶点会接收上一个超步发送给它的消息的*聚合值*，
重新计算新的顶点属性值，然后发送消息给它的邻居顶点用于下一个超步的计算。
与Pregel不一样，消息的生成机制更类似于GraphLab，它们通过triplet的函数并行地计算出来，
而且在计算消息的时候能够同时访问源顶点和目的顶点的属性。
没有接收到消息的顶点在下一个超步的计算中会被直接跳过。
当没有消息在传递时，Pregel运算符停止迭代，返回最终的图。

> 注意，和标准的Pregel实现不一样，在GraphX中节点只可以给它的邻居节点发送消息，
> 而且消息的构建通过一个用户定义的消息函数并行的执行。
> 这些限制允许在GraphX进行更多的优化。

下面是`Pregel`运算符的类型签名和一个实现（注意`graph.cache`的调用都被移除了）的*框架*：

```scala
class GraphOps[VD, ED] {
  def pregel[A]
      (initialMsg: A,
       maxIter: Int = Int.MaxValue,
       activeDir: EdgeDirection = EdgeDirection.Out)
      (vprog: (VertexId, VD, A) => VD,
       sendMsg: EdgeTriplet[VD, ED] => Iterator[(VertexId, A)],
       mergeMsg: (A, A) => A)
    : Graph[VD, ED] = {
    // 对于每一个顶点接收初始的消息
    var g = mapVertices( (vid, vdata) => vprog(vid, vdata, initialMsg) ).cache()
    // 计算消息
    var messages = g.mapReduceTriplets(sendMsg, mergeMsg)
    var activeMessages = messages.count()
    // 不断循环，直到没有消息传递或者达到了最大的迭代次数
    var i = 0
    while (activeMessages > 0 && i < maxIterations) {
      // 接收消息: -----------------------------------------------------------------------
      // 在接收消息的所有顶点上运行顶点程序
      val newVerts = g.vertices.innerJoin(messages)(vprog).cache()
      // 把新的顶点值合并到原图
      g = g.outerJoinVertices(newVerts) { (vid, old, newOpt) => newOpt.getOrElse(old) }.cache()
      // 发送消息: ------------------------------------------------------------------------------
      // 没有接收到消息的顶点不会出现在newVerts中，因此不会发送消息。
      // 更精确地说，
      // mapReduceTriplets的map阶段只会在和同时在activeDir和newVerts的顶点相关的边上触发
      messages = g.mapReduceTriplets(sendMsg, mergeMsg, Some((newVerts, activeDir))).cache()
      activeMessages = messages.count()
      i += 1
    }
    g
  }
}
```

注意到Pregel接收两个参数列表（即`graph.pregel(list1)(list2)`）。
第一个参数列表包含一些配置性的参数，包括初始消息值，
最大迭代次数和发送消息的边的方向（默认两个方向都发）。
第二个参数列表包含各种用户自定义函数，分别用于接收消息（节点函数`vprog`），
计算消息（`sendMsg`），以及合并消息（`mergeMsg`）。

我们能够使用Pregel运算符来表达计算，
比如如下的计算最短路径的例子：

```scala
import org.apache.spark.graphx._
// 引入随机生成图的库
import org.apache.spark.graphx.util.GraphGenerators
// 一个边的属性包含距离的图
val graph: Graph[Int, Double] =
  GraphGenerators.logNormalGraph(sc, numVertices = 100).mapEdges(e => e.attr.toDouble)
val sourceId: VertexId = 42 // The ultimate source
// 初始化图，使得除了源顶点，所有的顶点的距离为无穷大
val initialGraph = graph.mapVertices((id, _) => if (id == sourceId) 0.0 else Double.PositiveInfinity)
val sssp = initialGraph.pregel(Double.PositiveInfinity)(
  (id, dist, newDist) => math.min(dist, newDist), // 节点程序
  triplet => {  // 发送消息
    if (triplet.srcAttr + triplet.attr < triplet.dstAttr) {
      Iterator((triplet.dstId, triplet.srcAttr + triplet.attr))
    } else {
      Iterator.empty
    }
  },
  (a,b) => math.min(a,b) // 合并消息
  )
println(sssp.vertices.collect.mkString("\n"))
```

# Graph构建器
<a name="graph_builders"></a>

GraphX提供了很多从顶点和边的集合（RDD或者磁盘文件）中来构建Graph的方法。
这些构建器默认都不会重新划分图的边；相反，这些边会保留它们默认的划分方式（比如按照它们原来在HDFS中的分块来划分）。
`Graph.groupEdges`要求图被重新划分，因为它假设相同的边会被放置在同一个分片中，
所以在调用`groupEdges`之间必须调用`Graph.partitionBy`。

```scala
object GraphLoader {
  def edgeListFile(
      sc: SparkContext,
      path: String,
      canonicalOrientation: Boolean = false,
      minEdgePartitions: Int = 1)
    : Graph[Int, Int]
}
```

`GraphLoader.edgeListFile`提供了一种从磁盘上的边列表文件加载图的方法。
它解析格式如下的（源顶点id, 目的顶点id）二元组组成的邻接列表，跳过以`#`开头的注释行：

~~~
# This is a comment
2 1
4 1
1 2
~~~

它从上面指定的边中创建一个`Graph`，自动生成边所关联的顶点。所有的顶点和边的属性值默认为1。
`canonicalOrientation`参数允许重新调整边的方向为正向（`srcId < dstId`， 源顶点的id小于目的顶点id），
这对于连通分量算法来说是必须的。
`minEdgePartitions`参数指定了最少需要生成多少个边的分片，
可能会生成比指定更多的边分片，比如在HDFS文件有更多分块的情况下。

```scala
object Graph {
  def apply[VD, ED](
      vertices: RDD[(VertexId, VD)],
      edges: RDD[Edge[ED]],
      defaultVertexAttr: VD = null)
    : Graph[VD, ED]

  def fromEdges[VD, ED](
      edges: RDD[Edge[ED]],
      defaultValue: VD): Graph[VD, ED]

  def fromEdgeTuples[VD](
      rawEdges: RDD[(VertexId, VertexId)],
      defaultValue: VD,
      uniqueEdges: Option[PartitionStrategy] = None): Graph[VD, Int]

}
```


`Graph.apply`允许通过从顶点和边的RDD来构建Graph。对于冗余的顶点，会从中任意挑选一个，
而对于在边的RDD中出现但在顶点RDD中没有出现的顶点，则被赋予默认的属性值。

`Graph.fromEdges`允许仅从边的RDD构建Graph，自动创建边关联的顶点并赋予它们默认的属性。

`Graph.fromEdgeTuples`允许从边的元组的RDD来构建Graph，给每一条边赋予属性值值1，并自动创建边所关联的顶点并赋予它们默认的属性值。
它同时支持对边的去重；为了去重，需要传入一个`PartitionStrategy`的`Some`作为`uniqueEdges`参数
（比如`uniqueEdges = Some(PartitionStrategy.RandomVertexCut)`）。
需要使用划分策略来把重复的边放在同一个分片来实现去重。

# Vertex and Edge RDDs
# 顶点和边RDD
<a name="vertex_and_edge_rdds"></a>

GraphX为Graph中存储的顶点和边提供RDD视图。
然而，由于GraphX维护了顶点和边的优化数据结构，
而且这些数据结构提供了更多的功能，
顶点和边分别通过`VertexRDD`和`EdgeRDD`返回。
在这个部分我们将考察这些类型的一些有用的功能。

## VertexRDDs

`VertexRDD[A]`扩展了`RDD[(VertexID, A)]`而且限制了每一个`VertexID`只会出现*一次*。
进一步地说，`VertexRDD[A]`表示了属性类型是`A`的顶点的一个*集合*。
在内部，这通过把顶点属性保存在一个可复用的哈希表来实现。
因此，如果两个`VertexRDD`来源于同一个基础`VertexRDD`（比如通过`filter`或`mapValues`）,
那么它们能够在常数时间内完成join，不需要hash计算。
为了利用这个索引数据结构，`VertexRDD`提供了下面的功能：

```scala
class VertexRDD[VD] extends RDD[(VertexID, VD)] {
  // 过滤顶点集，但保留内部索引
  def filter(pred: Tuple2[VertexId, VD] => Boolean): VertexRDD[VD]
  // 改变顶点值而不改变id（保留内部索引）
  def mapValues[VD2](map: VD => VD2): VertexRDD[VD2]
  def mapValues[VD2](map: (VertexId, VD) => VD2): VertexRDD[VD2]
  // 把出现在other集合中的顶点从当前集合中删除
  def diff(other: VertexRDD[VD]): VertexRDD[VD]
  // 利用内部索引来（实质性地）加速的join运算
  def leftJoin[VD2, VD3](other: RDD[(VertexId, VD2)])(f: (VertexId, VD, Option[VD2]) => VD3): VertexRDD[VD3]
  def innerJoin[U, VD2](other: RDD[(VertexId, U)])(f: (VertexId, VD, U) => VD2): VertexRDD[VD2]
  // 使用当前RDD索引来加速输入RDD的reduceByKey运算
  def aggregateUsingIndex[VD2](other: RDD[(VertexId, VD2)], reduceFunc: (VD2, VD2) => VD2): VertexRDD[VD2]
}
```

需要注意的是，比如对于`filter`运算符，如何返回一个`VertexRDD`。
过滤实际上是通过`BitSet`来实现，因此复用了索引，保留了和其他`VertexRDD`做快速join的能力。
同样的，`mapValues`不允许`map`函数改变`VertexID`，
从而能够重用相同的`HashMap`数据结构。
`leftJoin`和`innerJoin`都能够鉴别出两个`VertexRDD`来源于同一个`HashMap`，
然后通过线性的扫描而不是耗时的点查询来实现join。

`aggregateUsingIndex`运算符对于高效地从一个`RDD[(VertexID, A)]`构建一个新的`VertexRDD`很有用。
从概念上讲，如果我们构建了一个`VertexRDD[B]`，
它包含的所有顶点是某个`RDD[(VertexID, A)]`的超集，
那我们可以重用这个索引来聚合和接下来索引`RDD[(VertexID, A)]`。
比如：

```scala
val setA: VertexRDD[Int] = VertexRDD(sc.parallelize(0L until 100L).map(id => (id, 1)))
val rddB: RDD[(VertexId, Double)] = sc.parallelize(0L until 100L).flatMap(id => List((id, 1.0), (id, 2.0)))
// 在rddB中200条记录
rddB.count
val setB: VertexRDD[Double] = setA.aggregateUsingIndex(rddB, _ + _)
// 在rddB中100条记录
setB.count
// 现在join A和B会很快！
val setC: VertexRDD[Double] = setA.innerJoin(setB)((id, a, b) => a + b)
```

## EdgeRDDs

`EdgeRDD[ED, VD]`扩展了`RDD[Edge[ED]]`，
通过`PartitionStrategy`中定义的划分策略中的一个来组织边的一个个分片。
在每一个分片内部，边的属性和邻接结构分开存储，
从而能够在属性值改变的时候被最大程度地重用。

`EdgeRDD`提供的三个附加的功能是：

```scala
// 改变边的属性值，同时保持结构
def mapValues[ED2](f: Edge[ED] => ED2): EdgeRDD[ED2, VD]
// 反转边的方向，重用属性和结构
def reverse: EdgeRDD[ED, VD]
// Join两个使用同样划分策略划分的EdgeRDD
def innerJoin[ED2, ED3](other: EdgeRDD[ED2, VD])(f: (VertexId, VertexId, ED, ED2) => ED3): EdgeRDD[ED3, VD]
```

在大多数情况下我们发现对于`EdgeRDD`的运算可以通过Graph运算符或者基础的`RDD`类中定义的运算符来实现。

# 优化表示

尽管详细地描述GraphX表示分布式的图的优化方法已经超出这份指南的范围，
一些高层次的理解能够帮助设计可扩展的算法和优化API的使用。
GraphX采用顶点分割（vertex-cut）的方法来进行分布式图划分。

![边分割 VS 节点分割](http://spark.apache.org/docs/latest/img/edge_cut_vs_vertex_cut.png)

GraphX在通过切割顶点而不是切割边来对图进行划分，
这样能够同时减少通信和存储的开销。
从逻辑上说，这种方法等同于指定每一条边分配到某一台机器，
同时允许一个顶点跨越多台机器。
具体的边分配策略取决于`PartitionStrategy`，
在不同的启发式策略中有很多不同的取舍。
用户可以使用`Graph.partitionBy`运算符重新划分这个图，从而在不同的策略中进行选择。
默认的划分策略是使用在图构建中所用的边的初始划分。
然而，用户可以很容易切换到2D-划分或其它在GraphX中包含的启发式划分策略。

![RDD图的表示](http://spark.apache.org/docs/latest/img/vertex_routing_edge_tables.png)

一旦边划分好之后，实现高效图并行计算的主要挑战在于高效地join顶点的属性和边的属性。
因为现实中的图的边的个数多于顶点的个数，
我们把顶点的属性值移动到边上（进行join）。
因为并不是所有的划分都能保证边和顶点相邻，
在实现类似`triplets`或`mapReduceTriplets`等需要join的运算符时，
我们在内部维护了一张路由表记录每一个顶点应该被广播到哪些机器上。

# 图算法
<a name="graph_algorithms"></a>

GraphX包含了一系列的图算法来简化分析的任务。
这些算法包含在包`org.apache.spark.graphx.lib`中，
能够直接通过`GraphOps`作为`Graph`的方法使用。
在这个部分中描述这些算法以及这些算法是如何被使用的。

## PageRank
<a name="pagerank"></a>

PageRank计算每一个顶点在图中的重要性，假设一条从*u*到*v*的边表示*u*给*v*的重要性投了一票。
如果一个Twitter用户被很多其他用户follow，那么这个用户的排名会很高。

GraphX提供了静态和动态的PageRank实现，作为`PageRank`伴生对象的方法。
静态的PageRank迭代固定的次数，而动态的PageRank算法不断地运行直到排名（rank值）收敛
（也就是值的改变量在特定容忍范围之内）。
`GraphOps`允许这些算法直接作为`Graph`的方法进行调用。

GraphX也包含了一个示例性的社交网络数据集，我们可以在这上面运行PageRank算法。
在`graphx/data/user.txt`中给出了一个用户集合，
在`graphx/data/followers.txt`中给出了一个关系集合。
我们通过下面的方式计算每一个用户的PageRank值：

```scala
// 加载边来构建图
val graph = GraphLoader.edgeListFile(sc, "graphx/data/followers.txt")
// 运行PageRank
val ranks = graph.pageRank(0.0001).vertices
// 把rank值和用户名关联起来
val users = sc.textFile("graphx/data/users.txt").map { line =>
  val fields = line.split(",")
  (fields(0).toLong, fields(1))
}
val ranksByUsername = users.join(ranks).map {
  case (id, (username, rank)) => (username, rank)
}
// 打印结果
println(ranksByUsername.collect().mkString("\n"))
```

## 连通分量

连通分量算法以连通分量中最小的顶点id作为这个连通分量的标签。
比如，在一个社交网络中，连通分量可以近似为一个聚类。
GraphX在`ConnectedComponents`中包含了这个算法的一个实现，
我们在PageRank节给出的数据集上计算连通分量如下：

```scala
// 和在PageRank的例子中一样，从数据集中加载图
val graph = GraphLoader.edgeListFile(sc, "graphx/data/followers.txt")
// 找到连通分量
val cc = graph.connectedComponents().vertices
// 把连通分量和用户名关联起来
val users = sc.textFile("graphx/data/users.txt").map { line =>
  val fields = line.split(",")
  (fields(0).toLong, fields(1))
}
val ccByUsername = users.join(cc).map {
  case (id, (username, cc)) => (username, cc)
}
// 打印结果
println(ccByUsername.collect().mkString("\n"))
```

## 三角形计数

当一个顶点的两个邻居之间有一条边，那一个顶点就是一个三角形的一部分。
GraphX在`TriangleCount`对象中实现了一个三角形计数的算法，
它能够统计出经过每一个顶点的三角形的数目，
提供一个测量聚类的方法。
我们在PageRank节的社交网络数据集上计算三角形的数目。

**注意`TriangleCount`需要节点的边是按照标准的方向（`srcId < dstId`）而且图通过`Graph.partitionBy`划分。**

```scala
// 按照标准的方向加载边并划分图
val graph = GraphLoader.edgeListFile(sc, "graphx/data/followers.txt", true).partitionBy(PartitionStrategy.RandomVertexCut)
// 找到每一个顶点的三角形个数
val triCounts = graph.triangleCount().vertices
// 把三角形个数和用户名关联起来
val users = sc.textFile("graphx/data/users.txt").map { line =>
  val fields = line.split(",")
  (fields(0).toLong, fields(1))
}
val triCountByUsername = users.join(triCounts).map { case (id, (username, tc)) =>
  (username, tc)
}
// 打印结果
println(triCountByUsername.collect().mkString("\n"))
```

# 示例

假设我想要从文本文件构建一个图，
限制图只包含重要的关系和用户，
在这个子图上面运行PageRank，
最后返回头几位（top）用户的属性。
使用GraphX，只需要很少行数的代码就可以完成所有的这些事情：

```scala
// 连接到Spark集群
val sc = new SparkContext("spark://master.amplab.org", "research")

// 加载用户数据然后解析成用户id和属性列表
val users = (sc.textFile("graphx/data/users.txt")
  .map(line => line.split(",")).map( parts => (parts.head.toLong, parts.tail) ))

// 解析边的数据（数据格式已经是userId -> userId）
val followerGraph = GraphLoader.edgeListFile(sc, "graphx/data/followers.txt")

// 附加用户属性
val graph = followerGraph.outerJoinVertices(users) {
  case (uid, deg, Some(attrList)) => attrList
  // 有些用户可能没有属性，我们把它们设为空
  case (uid, deg, None) => Array.empty[String]
}

// 限制图只包含具有用户名（username）和姓名（name）的用户
val subgraph = graph.subgraph(vpred = (vid, attr) => attr.size == 2)

// 计算PageRank
val pagerankGraph = subgraph.pageRank(0.001)

// 得到top用户的属性
val userInfoWithPageRank = subgraph.outerJoinVertices(pagerankGraph.vertices) {
  case (uid, attrList, Some(pr)) => (pr, attrList.toList)
  case (uid, attrList, None) => (0.0, attrList.toList)
}

println(userInfoWithPageRank.vertices.top(5)(Ordering.by(_._2._1)).mkString("\n"))
```