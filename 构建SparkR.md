## 安装rJava

首先使用`sudo R CMD javareconf JAVA_HOME="$JAVA_HOME"`配置在R中使用的Java。

然后使用`sudo R`启动解释器，

之后：

```
> install.packages("rJava")
```

安装rJava。



## 安装testthat

使用`sudo R`启动R解释器，然后：

```
> install.packages("testthat")
```

安装testthat。

## build SparkR:

### 获取SparkR的源码：

```
git clone https://github.com/amplab-extras/SparkR-pkg.git
cd SparkR-pkg
```

### 使用maven构建SparkR:

```
USE_MAVEN=1 ./install-dev.sh
```

## 使用SparkR示例

### Pi

```
./sparkR examples/pi.R local[2]
```

### 运行所有测试

```
./run-tests.sh
```

## 更多示例

请参考源码中examples目录下的R代码。