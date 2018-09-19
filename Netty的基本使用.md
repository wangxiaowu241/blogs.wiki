# 	Netty的基本使用

## 介绍

netty是一款基于NIO的高性能网络框架，它对JDK中的NIO做了封装和优化，提供了更好的性能的同时，降低了使用的难度。netty支持NIO中的select、poll、epoll（仅Linux）等。关于这三者及BIO、NIO、AIO的介绍请看https://segmentfault.com/a/1190000003063859。同时，netty还支持HTTP、HTTPS、websocket协议，并提供了开箱即用的一些基类。

## 官网服务端最佳实践

```java
public class DiscardServer {
    
    private int port;
    
    public DiscardServer(int port) {
        this.port = port;
    }
    
    public void run() throws Exception {
        EventLoopGroup bossGroup = new NioEventLoopGroup(); // (1)
        EventLoopGroup workerGroup = new NioEventLoopGroup();
        try {
            ServerBootstrap b = new ServerBootstrap(); // (2)
            b.group(bossGroup, workerGroup)
             .channel(NioServerSocketChannel.class) // (3)
             .childHandler(new ChannelInitializer<SocketChannel>() { // (4)
                 @Override
                 public void initChannel(SocketChannel ch) throws Exception {
                     ch.pipeline().addLast(new DiscardServerHandler());
                 }
             })
             .option(ChannelOption.SO_BACKLOG, 128)          // (5)
             .childOption(ChannelOption.SO_KEEPALIVE, true); // (6)
    
            // Bind and start to accept incoming connections.
            ChannelFuture f = b.bind(port).sync(); // (7)
    
            // Wait until the server socket is closed.
            // In this example, this does not happen, but you can do that to gracefully
            // shut down your server.
            f.channel().closeFuture().sync();
        } finally {
            workerGroup.shutdownGracefully();
            bossGroup.shutdownGracefully();
        }
    }
    
    public static void main(String[] args) throws Exception {
        int port;
        if (args.length > 0) {
            port = Integer.parseInt(args[0]);
        } else {
            port = 8080;
        }
        new DiscardServer(port).run();
    }
}
```

1.NioEventLoopGroup是一个多线程事件驱动IO操作类。netty对不同的传输提供了多样的EventLoopGroup实现，我们这里是将netty作为服务端使用，因此这里有两个NioEventLoopGroup。其中一个称为boss，负责接收连接请求，另外一个称为worker，负责处理具体的channel。EventLoopGroup是基于JDK的线程池进行封装的实现，boss和worker可以设置不同的线程数，默认情况下，boss线程池中线程数量为1个，worker中的线程数量为2*CPU。

2.ServerBootstrap是服务端启动的引导类。

3.指定使用NioServerSocketChannel来建立请求连接。

4.构造一系列channelHandler处理链来组成ChannelPipeline。

5.option用来配置一些channel的参数，配置的参数会被ChannelConfig使用。