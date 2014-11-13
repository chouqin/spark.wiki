Scikit-learn依赖于scipy，scipy的安装依赖于BLAS和LAPACK这两个C库。

* 首先安装依赖的C库：

```
sudo yum install blas-devel lapack-devel
```

* 然后设置相应的环境变量：

```
export BLAS=/usr/lib64/libblas.a
export LAPACK=/usr/lib64/liblapack.a
```

否则会报

```
Blas (http://www.netlib.org/blas/) libraries not found.
    Directories to search for the libraries can be specified in the
    numpy/distutils/site.cfg file (section [blas]) or by setting
    the BLAS environment variable.
```
这样的错。

* 安装numpy

解压numpy的源码，然后切换到源码目录，运行`sudo /home/tops/bin/python setup.py install`即可。

* 安装scipy

解压scipy的源码，然后切换到源码目录，运行`sudo /home/tops/bin/python setup.py install`即可。

* 安装scikit-learn

解压scikit-learn的源码，然后切换到源码目录，运行`sudo /home/tops/bin/python setup.py install`即可。
