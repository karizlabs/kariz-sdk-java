/**
 * Official Java client for KARIZ Queue.
 *
 * <p>Start with {@link net.kariz.Kariz}, obtain a queue handle with
 * {@link net.kariz.Kariz#queue(String)}, publish with
 * {@link net.kariz.queue.Queue#send(Object, net.kariz.queue.SendOptions)} and consume with
 * {@link net.kariz.queue.Queue#consume(net.kariz.queue.Handler, net.kariz.queue.ConsumeOptions)}.
 */
package net.kariz;
