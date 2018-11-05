一、继承结构

![image-20181102181729701](/Users/wangwangxiaoteng/Library/Application Support/typora-user-images/image-20181102181729701.png)

从上图可以看到，NioEventLoop实际上是一个线程池，继承了netty中的抽象类SingleThreadEventExecutor，追本逐源，而SingleThreadEventExecutor本身又是Excutor的实现类。

SingleThreadEventExecutor的execute方法调用了自己的startThread方法，startThread又调用了doStartThread方法。

```java
private void doStartThread() {
    assert thread == null;
    executor.execute(new Runnable() {
        @Override
        public void run() {
            thread = Thread.currentThread();
            if (interrupted) {
                thread.interrupt();
            }
            	//调用了子类的run方法
                SingleThreadEventExecutor.this.run();
                success = true;
        }
    });
}
```

NioEventLoop正好是SingleThreadEventExecutor的子类，看下NioEventLoop的run方法。

```java
protected void run() {
    //一直在循环
    for (;;) {
        try {
            switch (selectStrategy.calculateStrategy(selectNowSupplier, hasTasks())) {
                case SelectStrategy.CONTINUE:
                    continue;
                case SelectStrategy.SELECT:
                    //wakenUp=new AomicBoolean();每次select将wakenup设置为false
                    select(wakenUp.getAndSet(false));
                    if (wakenUp.get()) {
                        selector.wakeup();
                    }
                default:
            }
            		//.....
                    processSelectedKeys();   
                    runAllTasks(ioTime * (100 - ioRatio) / ioRatio);
            }
        } catch (Throwable t) {
            handleLoopException(t);
        }
        // Always handle shutdown even if the loop processing threw an exception.
       
    }
}
```

暂且先不分析calculateStrategy方法，先看下面的主干。

分别是select方法，processSelectedKeys方法及runAllTasks方法。

从方法名可以简单猜下，这三个方法分别是负责循环处理channel，返回selectedKey，处理selectedKeys，并封装成NioTask，及执行这些NioTasks。

分别仔细看下这三个方法。

select方法。

```java
private void select(boolean oldWakenUp) throws IOException {
        Selector selector = this.selector;
        try {
            int selectCnt = 0;
            long currentTimeNanos = System.nanoTime();
            long selectDeadLineNanos = currentTimeNanos + delayNanos(currentTimeNanos);

            for (;;) {
                long timeoutMillis = (selectDeadLineNanos - currentTimeNanos + 500000L) / 1000000L;
                if (timeoutMillis <= 0) {
                    //当select超时时，结束循环
                    if (selectCnt == 0) {
                        selector.selectNow();
                        selectCnt = 1;
                    }
                    break;
                }

                // If a task was submitted when wakenUp value was true, the task didn't get a chance to call
                // Selector#wakeup. So we need to check task queue again before executing select operation.
                // If we don't, the task might be pended until select operation was timed out.
                // It might be pended until idle timeout if IdleStateHandler existed in pipeline.
                //如果有任务队列有任务的时候，且乐观锁获得锁时，退出循环
                if (hasTasks() && wakenUp.compareAndSet(false, true)) {
                    selector.selectNow();
                    selectCnt = 1;
                    break;
                }

                int selectedKeys = selector.select(timeoutMillis);
                selectCnt ++;
                long time = System.nanoTime();
                if (time - TimeUnit.MILLISECONDS.toNanos(timeoutMillis) >= currentTimeNanos) {
                    // timeoutMillis elapsed without anything selected.
                    selectCnt = 1;
                } else if (SELECTOR_AUTO_REBUILD_THRESHOLD > 0 &&
                        selectCnt >= SELECTOR_AUTO_REBUILD_THRESHOLD) {
                    //当select循环次数超过一定次数时，退出循环，避免空轮训，并且重建selector
                    rebuildSelector();
                    selector = this.selector;

                    // Select again to populate selectedKeys.
                    selector.selectNow();
                    selectCnt = 1;
                    break;
                }

                currentTimeNanos = time;
            }
        } catch (CancelledKeyException e) {
            if (logger.isDebugEnabled()) {
                logger.debug(CancelledKeyException.class.getSimpleName() + " raised by a Selector {} - JDK bug?",
                        selector, e);
            }
            // Harmless exception - log anyway
        }
    }
```

可以看出，select方法主要就是轮询处理channel，一旦有channel read 就跳出循环。或者当select空轮训超过一定次数及超时后，也会跳出循环。

再看processSelectedKeys方法。

```java
private void processSelectedKeys() {
    if (selectedKeys != null) {
        processSelectedKeysOptimized();
    } else {
        processSelectedKeysPlain(selector.selectedKeys());
    }
}
```

```java
private void  processSelectedKeysOptimized() {
    for (int i = 0; i < selectedKeys.size; ++i) {
        final SelectionKey k = selectedKeys.keys[i];
        // null out entry in the array to allow to have it GC'ed once the Channel close
        // See https://github.com/netty/netty/issues/2363
        selectedKeys.keys[i] = null;

        final Object a = k.attachment();

        if (a instanceof AbstractNioChannel) {
            processSelectedKey(k, (AbstractNioChannel) a);
        } else {
            @SuppressWarnings("unchecked")
            NioTask<SelectableChannel> task = (NioTask<SelectableChannel>) a;
            processSelectedKey(k, task);
        }

        if (needsToSelectAgain) {
            // null out entries in the array to allow to have it GC'ed once the Channel close
            // See https://github.com/netty/netty/issues/2363
            selectedKeys.reset(i + 1);

            selectAgain();
            i = -1;
        }
    }
}
```



```java
private void processSelectedKeysPlain(Set<SelectionKey> selectedKeys) {
    // check if the set is empty and if so just return to not create garbage by
    // creating a new Iterator every time even if there is nothing to process.
    // See https://github.com/netty/netty/issues/597
    //判空，
    if (selectedKeys.isEmpty()) {
        return;
    }

    Iterator<SelectionKey> i = selectedKeys.iterator();
    for (;;) {
        final SelectionKey k = i.next();
        final Object a = k.attachment();
        i.remove();

        if (a instanceof AbstractNioChannel) {
            //boss线程池处理连接请求
            processSelectedKey(k, (AbstractNioChannel) a);
        } else {
            @SuppressWarnings("unchecked")
            NioTask<SelectableChannel> task = (NioTask<SelectableChannel>) a;
            //worker线程池处理具体逻辑请求
            processSelectedKey(k, task);
        }

        if (!i.hasNext()) {
            break;
        }

        if (needsToSelectAgain) {
            selectAgain();
            selectedKeys = selector.selectedKeys();

            // Create the iterator again to avoid ConcurrentModificationException
            if (selectedKeys.isEmpty()) {
                break;
            } else {
                i = selectedKeys.iterator();
            }
        }
    }
}
```

粗略看来processSelectedKeysPlain方法就是比processSelectedKeysOptimized方法多了一步判空。具体处理selectedKey均在processSelectedKey方法中，有了重载，一个方法参数是NioTask，是worker线程处理具体IO操作请求的，而另外一个方法其中参数是AbstractNioChannel，是用来处理具体连接请求的。

再看一下runAllTasks方法

```java
protected boolean runAllTasks() {
    assert inEventLoop();
    boolean fetchedAll;
    boolean ranAtLeastOne = false;

    do {
        //至少执行一次
        //从定时任务队列中获得对列头部
        fetchedAll = fetchFromScheduledTaskQueue();
        if (//执行队列中 的所有任务
            runAllTasksFrom(taskQueue)
        ) {
            ranAtLeastOne = true;
        }
    } while (!fetchedAll); // keep on processing until we fetched all scheduled tasks.

    if (ranAtLeastOne) {
        lastExecutionTime = ScheduledFutureTask.nanoTime();
    }
    afterRunningAllTasks();
    return ranAtLeastOne;
}
```



```java
private boolean fetchFromScheduledTaskQueue() {
    long nanoTime = AbstractScheduledEventExecutor.nanoTime();
    //从scheduledTaskQueue中获得head节点任务
    Runnable scheduledTask  = pollScheduledTask(nanoTime);
    while (scheduledTask != null) {
        //获取到头节点
        if (!taskQueue.offer(scheduledTask)) {
            //如果taskQueue没加成功head节点任务，将head节点任务重新放入scheduledTaskQueue
            // No space left in the task queue add it back to the scheduledTaskQueue so we pick it up again.
            scheduledTaskQueue().add((ScheduledFutureTask<?>) scheduledTask);
            return false;
        }
        scheduledTask  = pollScheduledTask(nanoTime);
    }
    return true;
}
```

```java
protected final boolean runAllTasksFrom(Queue<Runnable> taskQueue) {
    //从taskQueue中获取头节点
    Runnable task = pollTaskFrom(taskQueue);
    if (task == null) {
        return false;
    }
    //遍历taskQueue执行NioTask
    for (;;) {
        //安全执行task任务
        safeExecute(task);
        //再从taskQueue中获取头部节点任务
        task = pollTaskFrom(taskQueue);
        if (task == null) {
            return true;
        }
    }
}
```

safeExecute方法其实就是调用了Runnable的run方法，只不过会忽略跑出的所有异常

```java
protected static void safeExecute(Runnable task) {
    try {
        task.run();
    } catch (Throwable t) {
        logger.warn("A task raised an exception. Task: {}", task, t);
    }
}
```

总结一下：

select方法主要是轮询处理NIO中的channel，processSelectedKeys方法主要是处理SelectedKey，SelectedKey分为AbstractNioChannel和NioTask，分别由boss线程和worker线程处理。runAllTasks方法就是worker线程具体处理NioTask的方法了。