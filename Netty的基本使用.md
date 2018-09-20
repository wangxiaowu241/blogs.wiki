# 	Netty的基本使用

## 介绍

netty是一款基于NIO的高性能网络框架，它对JDK中的NIO做了封装和优化，提供了更好的性能的同时，降低了使用的难度。netty支持NIO中的select、poll、epoll（仅Linux）等。关于这三者及BIO、NIO、AIO的介绍请看https://segmentfault.com/a/1190000003063859

同时，netty还支持HTTP、HTTPS、websocket协议，并提供了开箱即用的一些基类。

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

1. NioEventLoopGroup是一个多线程事件驱动IO操作类。netty对不同的传输提供了多样的EventLoopGroup实现，我们这里是将netty作为服务端使用，因此这里有两个NioEventLoopGroup。其中一个称为boss，负责接收连接请求，另外一个称为worker，负责处理具体的channel。EventLoopGroup是基于JDK的线程池进行封装的实现，boss和worker可以设置不同的线程数，默认情况下，boss线程池中线程数量为1个，worker中的线程数量为2*CPU。
2. ServerBootstrap是服务端启动的引导类。
3. 指定使用NioServerSocketChannel来建立请求连接。
4. 构造一系列channelHandler处理链来组成ChannelPipeline。
5. option用来配置一些channel的参数，配置的参数会被ChannelConfig使用。
6. 另外：示例中的DiscardServerHandler是继承了ChannelInboundHandlerAdapter，复写了channelRead和exceptionCaught方法。

## 官网客户端最佳实践

```
public class TimeClient {
    public static void main(String[] args) throws Exception {
        String host = args[0];
        int port = Integer.parseInt(args[1]);
        EventLoopGroup workerGroup = new NioEventLoopGroup();
        
        try {
            Bootstrap b = new Bootstrap(); // (1)
            b.group(workerGroup); // (2)
            b.channel(NioSocketChannel.class); // (3)
            b.option(ChannelOption.SO_KEEPALIVE, true); // (4)
            b.handler(new ChannelInitializer<SocketChannel>() {
                @Override
                public void initChannel(SocketChannel ch) throws Exception {
                    ch.pipeline().addLast(new TimeClientHandler());
                }
            });
            
            // Start the client.
            ChannelFuture f = b.connect(host, port).sync(); // (5)

            // Wait until the connection is closed.
            f.channel().closeFuture().sync();
        } finally {
            workerGroup.shutdownGracefully();
        }
    }
}
```

1.  客户端引导类使用Bootstrap。
2. 客户端只需要一个NioEventLoopGroup即可,因为无需单独处理连接和IO操作。
3. 指定建立连接的方式为NioSocketChannel。
4. option用来配置一些channel的参数，配置的参数会被ChannelConfig使用。
5. 连接到指定的IP和端口



## Netty的核心组件简介

1. ServerBootStrap、BootStrap

   - ServerBootStrap是服务端应用启动引导类，使用这个类只需绑定本地端口即可，简单的使用方法即是使用main方法调用即可，无需依赖Tomcat、WebLogic容器等。


   - BootStrap是客户端应用启动引导类，此类需要绑定连接到服务端的host和port，也可以使用main方法直接启动即可，不依赖于Tomcat、Jboss容器。

2. NioEventLoopGroup、NioEventLoop

   服务端一般可使用一个或两个NioEventLoopGroup（推荐）来处理channel（等同于JDK中的socket）的连接及IO操作。NioEventLoopGroup是NIO的EventLoopGroup具体实现，而EventLoopGroup也继承了ScheduledExecutorService，即NioEventLoopGroup本身是一个线程池，那么NioEventLoopGroup也提供了一些构造方法去构造NioEventLoopGroup。一般boss的NioEventLoopGroup的线程大小为1，worker的NioEventLoopGroup为2*cpu。boss的NioEventLoopGroup负责处理 客户端的连接请求，worker的NioEventLoopGroup负责处理具体的IO操作等。

   EventLoop 定义了 Netty 的核心抽象，用于处理连接的生命周期中所发生的事件。NioEventLoop是具体处理channel连接及IO操作的类，一个channel在其生命周期只和一个NioEventLoop绑定，一个NioEventLoop可以同时处理多个channel。NioEventLoop使用select（）不断轮询其管理的channel，直至接收到客户端的数据。

3. NioServerSocketChannel、NioSocketChannel

   NioServerSocketChannel是netty为非阻塞同步IO提供的服务端socket连接类，NioSocketChannel是netty为非阻塞同步IO提供的客户端socket连接类。

   bootstrap类在引导服务时指定channel类型，服务端接收新连接时便使用NioServerSocketChannel创建新的channel，客户端使用NioSocketChannel建立连接。

4. ChannelHandler、ChannelInboundHandler、ChannelOutboundHandler

   ChannelHandler接口为处理入站和出站数据的应用程序逻辑的容器。ChannelInboundHandler、ChannelOutboundHandler是ChannelHandler的子接口，分别是进站时处理类的接口和出站时处理类的接口。即ChannelInboundHandler提供了服务端接收数据时处理的接口，提供了一些方法，如channelRegisteredchannelUnregistered，channelActive，channelInactive，channelRead方法等，ChannelOutboundHandler提供了服务端返回数据时做一些处理的接口。

5. ChannelInboundHandlerAdapter、ChannelOutboundHandlerAdapter

   ChannelInboundHandlerAdapter和ChannelOutboundHandlerAdapter分别是ChannelInboundHandler和ChannelOutboundHandler的基础实现类，我们自定义的handler最好继承这两个，尽可能只重写自己需要的方法。

6. ChannelPipeline

   ChannelPipeline控制着ChannelHandler的流转，所有的ChannelHandler都在ChannelPipeline上流转。

7. ChannelHandlerContext

   ChannelHandlerContext是ChannelPipeline与ChannelHandler之间的上下文。
  
   <pre>
 *                                                 I/O Request
 *                                            via {@link Channel} or
 *                                        {@link ChannelHandlerContext}
 *                                                      |
 *  +---------------------------------------------------+---------------+
 *  |                           ChannelPipeline         |               |
 *  |                                                  \|/              |
 *  |    +---------------------+            +-----------+----------+    |
 *  |    | Inbound Handler  N  |            | Outbound Handler  1  |    |
 *  |    +----------+----------+            +-----------+----------+    |
 *  |              /|\                                  |               |
 *  |               |                                  \|/              |
 *  |    +----------+----------+            +-----------+----------+    |
 *  |    | Inbound Handler N-1 |            | Outbound Handler  2  |    |
 *  |    +----------+----------+            +-----------+----------+    |
 *  |              /|\                                  .               |
 *  |               .                                   .               |
 *  | ChannelHandlerContext.fireIN_EVT() ChannelHandlerContext.OUT_EVT()|
 *  |        [ method call]                       [method call]         |
 *  |               .                                   .               |
 *  |               .                                  \|/              |
 *  |    +----------+----------+            +-----------+----------+    |
 *  |    | Inbound Handler  2  |            | Outbound Handler M-1 |    |
 *  |    +----------+----------+            +-----------+----------+    |
 *  |              /|\                                  |               |
 *  |               |                                  \|/              |
 *  |    +----------+----------+            +-----------+----------+    |
 *  |    | Inbound Handler  1  |            | Outbound Handler  M  |    |
 *  |    +----------+----------+            +-----------+----------+    |
 *  |              /|\                                  |               |
 *  +---------------+-----------------------------------+---------------+
 *                  |                                  \|/
 *  +---------------+-----------------------------------+---------------+
 *  |               |                                   |               |
 *  |       [ Socket.read() ]                    [ Socket.write() ]     |
 *  |                                                                   |
 *  |  Netty Internal I/O Threads (Transport Implementation)            |
 *  +-------------------------------------------------------------------+

8. ByteBuf

9. ChannelFuture

10. ChannelOption