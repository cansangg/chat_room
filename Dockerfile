# 1. 拉取基础系统镜像（Ubuntu 24.04 自带支持 C++23 的 g++）
FROM ubuntu:24.04

# 2. 在构建镜像时安装编译器与 MySQL/Redis C 客户端开发库
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y \
    g++ \
    libmysqlclient-dev \
    libhiredis-dev \
    && rm -rf /var/lib/apt/lists/*

# 3. 进入容器内的 /app 目录，把项目源码复制进去
WORKDIR /app
COPY . .

# 4. 在容器内编译生成 Linux 可执行文件 server.exe
RUN g++ src/server.cpp -std=c++23 -O2 -Iinclude -Ithird_party -pthread -lmysqlclient -lhiredis -o server.exe

# 5. 声明端口（仅作说明），并指定容器启动后自动运行的命令
EXPOSE 8080
CMD ["./server.exe"]