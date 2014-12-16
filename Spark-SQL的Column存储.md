## ColumnBuilder

* initialize: 初始化
* appendFrom: 把一个Row　append到当前的buffer
* columnStats: 统计数据

### BasicColumnBuilder

直接调用类型的append和extract函数

### NullableColumnBuilder

### CompressibleColumnBuilder

## compression

### Encoder
* gatherCompressibilityStats: 根据一行的信息，收集统计信息
* compressedSize
* uncompressedSize
* compressionRatio
* compress

### Decoder

* next: 把一列写入当前行
* hasNext

## CompreesionScheme

* typeId
* supports: 是否支持某一个columnType
* encoder: 返回特定类型的encoder
* decoder: 根据一个byteBuffer，返回一个特定类型的decoder
* 

## ColumnStats

## ColumnType

有两个类型：T, JvmType，分别代表Scala类型和Java类型，
T是NativeType

* extract
* append
* getField: 从Row获取某一个列的数据
* copyField: 拷贝数据