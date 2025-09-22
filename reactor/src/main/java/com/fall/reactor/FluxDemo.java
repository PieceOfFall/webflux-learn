package com.fall.reactor;

import reactor.core.publisher.Flux;

import java.io.IOException;
import java.time.Duration;

public class FluxDemo {
    public static void a(String[] args) throws IOException {
        // Mono:    0或1个元素的流
        // Flux:    n个元素的流
        // 发布者发布数据流： 源头

        // 1.多元素的流
        var just = Flux.just(1, 2, 3, 4, 5);

        // 流不消费就没用；消费就是订阅
        just.subscribe(System.out::print);
        // 一个数据流可以有很多消费者
        just.subscribe(System.out::println);
        // 对于所有消费者都是一样的：广播模式

        System.out.println("=".repeat(10));
        var intervalFlux = Flux.interval(Duration.ofSeconds(1)); // 每秒产生一个从0开始的递增数字

        intervalFlux.subscribe(System.out::println);

        // Flux内也可以是0个元素
        var empty = Flux.<Integer>empty();
        empty.subscribe(System.out::println);

        System.in.read();
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        // FLux流事件

        // range方法接受指定范围的元素
        var flux = Flux.range(1,10);

        // delayElements可以将数据流整流，规定流速
        var delayFlux = flux.delayElements(Duration.ofSeconds(1));

        // 流内容处理结束事件
        var hintOverFlux = flux.doOnComplete(()-> System.out.println("empty流结束了"));
        hintOverFlux.subscribe(System.out::println);

        // 流处理取消事件
        var hintCancelFlux = delayFlux.doOnCancel(()->{
            System.out.println("流已被取消");
        });
        var disposable = hintCancelFlux.subscribe(System.out::println);

        var cancelThread = new Thread(disposable::dispose);

        Thread.sleep(5000);
        cancelThread.start();

        System.in.read();
    }
}
