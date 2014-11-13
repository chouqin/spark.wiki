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

## 几个重要的类

### Analyzer

处理FunctionRegistry, CataLog

### LogicalPlan

logicalRDD继承logicalPlan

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




## 疑问

1. 唯一的id在哪体现
2. FixedPoint如果maxIteration到了还没有到达FixPoint会不会出错
3. 这些Batch如何分组，组内及组间的顺序，次数（Strategy）的选择等是如何考虑的？有理论保证？
 