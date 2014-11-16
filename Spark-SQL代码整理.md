# Spark SQL代码整理

## core

### SQLContext

* DDLParser: 处理Definition的命令，默认使用ddlParser，否则使用SqlParser
* parseSql: 得到LogicalPlan
* executeSql和executePlan: 返回QueryExecution
* logicalPlan隐式转换为SchemaRDD
* createSchemaRDD: rdd -> rowrdd -> logicalrdd -> schemardd
* baseRelationToSchemaRDD: baseRelation -> logicalRelation -> schemaRDD
* registerRDDAsTable dropTempTable
* tryUncacheQuery函数
* 

### SparkPlanner

继承SparkStrategies，把逻辑计划转换成物理计划

* codeGenEnabled: 有时间研究一下codeGen是怎么回事
* pruneFilterProject: 优化的步骤，细节还没看明白


具体的几个过程，看QueryExecution就可以了。`QueryExecution.toRdd`返回`RDD[Row]`


### UDFRegistration

用于注册函数到functionRegistry，代码是自动生成的。

### FunctionRegistry

函数注册表，通过name索引。

注册是FunctionBuilder: Seq[Expression] => Expression

目前来看SQLContext也支持FunctionRegistry了。

### ScalaUdf

根据不同的函数参数个数，定义eval函数，核心思想就是调用函数求值。

### Catalog

用于查找表, name => LogicalPlan

* lookUpRelation 返回LogicalPlan
* processDataBaseAndTableName 在大小写不敏感的情况下都转换为小写
* 注意通过SubQuery来处理alias的情况

### Analyzer

处理UnresolvedAttribute和UnresolvedRelation

如果在同一个PlanTree中出现了一个MultiInstanceRelation的多次，
把其中的每次出现替换为newInstance，这样能够保证每个expression id是unique的。

### RuleExecutor

就是定义了很多的batch，然后一个个执行。

### HiveTypeCoercion

对应于Hive的类型转换。

### DataTypeConversion

类型之间相互转换



## 几个重要的类

### Analyzer

处理FunctionRegistry, CataLog

### QueryPlan

* output: Seq[Attribute]
* outputSet: AttributeSet
* references: AttributeSet, expression的reference
* inputSet: children的output
* missingInput: references - inputSet
* expressions: 得到当前的所有expressions
* schema: 根据output反射出schema
* 

主要是这个productIterator不是很理解

### LogicalPlan

logicalRDD继承logicalPlan，

* cleanArgs: 把expression（children的output?）都用`BindReferences.bindReference`　转换一遍。
* resolveChildren, resolve, 把一个string转换为NamedAttribute。
根据children的output，和这个名字的匹配，转换为Alias或者Attribute。

### Catalog

* lookupRelation返回LogicalPlan

### SchemaRDD

定义了LINQ方法，返回新的SchemaRDD。

重载一些RDD里面定义的函数。

需要了解Expression这个结构

#### SchemaRDDLike

一个trait，一些属性和方法：

* baseLogicalPlan
* baseSchemaRDD
* schemaString
* saveAsTable, insertIntoTable等

### Expression

* EvaluatedType: 最窄的可能的类型，返回的类型
* foldable: 能够静态求值
* nullable
* references: AttributeSet
* eval: 返回这个表达式的求值，对于特定的一行
* resolved: 当children都已经resolved之后
* dataType: 和EvaluatedType有什么区别？
* n1，n2, f2, i2, c2: 根据当前的dataType是不是特定的类型，然后eval的时候对类型进行转换。
* 特定的Expression实现resolved, dataType和eval函数


#### BoundReference

把一个attribute绑定到一个input的ordinal。

### Attribute & AttributeReference

#### NamedExpression

* newExprId: 获取唯一的id
* name
* exprId
* qualifiers: Seq[String]
* toAttribute
* metadata: 值只能为特定类型的map

#### Attribute

继承自NamedExpression

* reference是自身
* withNullability, withQualifiers, withName: 返回Attribute

#### Alias

child, name

#### AttributeReference

继承Attribute,引用当前树中的另外一个attribute。
应该exprId指向的是被引用的Attribute，因为名字会重名。
使用withName来新建一个心得AttributeReference。

* name
* datatype,
* eval: 会抛错？那应该怎么eval

#### UnResolvedAttribute

继承Attribute，只有一个属性name


#### UnResolvedFunction

继承自Expression，

#### Star

继承Attribute，有一个expand函数，传入一个Seq[Attribute]，返回Seq[NamedExpression]，只qualifiers包含table的Attribute



#### AttributeSet

正如名字，使用expression id 来判断两个attribute是否相等。

### Execution

#### SparkPlan

* outputPartitioning: 
* requiredChildDistribution
* execute: 返回RDD[Row]
* newProjection, newPredicate, newOrdering

PhysicalPlan对应的部分。每一个PhysicalPlan定义execute函数，对应于在Spark上执行这个Plan。

#### basicOperation

都比较简单，直接转换为RDD的每一个partition的操作

#### aggregate

比较复杂，还没看明白。

#### command类型

重载了sideEffectResult。

#### Generate

类似于flatMap。


## 疑问

1. 唯一的id在哪体现
2. FixedPoint如果maxIteration到了还没有到达FixPoint会不会出错
3. 这些Batch如何分组，组内及组间的顺序，次数（Strategy）的选择等是如何考虑的？有理论保证？
4. 需要分析SQL的解析生成了一颗什么样的树，然后才能知道Analyzer在做一些什么
 