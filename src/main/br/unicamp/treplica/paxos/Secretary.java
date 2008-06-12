/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package br.unicamp.treplica.paxos;

import java.io.Serializable;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;

import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;
import br.unicamp.treplica.common.Transport;
import br.unicamp.treplica.paxos.ledger.Ledger;

/**
 * The secretary implements an I/O helper object that concentrates and orders
 * I/O operations. The purpose of this class is to take costly I/O out
 * of the main synchronization block of the algorithm, allowing operation
 * grouping and operation parallelism. Specifically, it will flush ledger
 * changes (through the scribe), send protocol messages (through the
 * transport) and deliver application messages (to a delivery queue). <p>
 * 
 * Ledger changes are the synchronization point of this class. They must be
 * flushed strictly in the order they were created, and have dependent
 * actions that can only be performed after the flush completes. The
 * secretary enforces this behavior. A flush of the secretary will flush the
 * ledger, wait for it to finish and perform all dependent actions queued 
 * after the last flush. The secretary may optimize these I/O operations by
 * grouping them or dispatching them concurrently, but it always respects
 * the described ordering behavior.  <p>  
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Secretary  {

    protected Scribe scribe;
    protected Transport transport;
    protected LinkedList deliveryQueue; /* shared with PaxosPersistentQueue, messages are delivered to Learner */
                                        /* output to the application */
    
    protected LinkedList actionQueue;   /* Paxos actions are queued here, sister queue inside Scribe */
    protected Object flushedQueuesMonitor; /* producer-consumer */
    protected LinkedList flushedChangeQueue; /* unidirectional channel from Secretary to Scribe */
    protected LinkedList flushedActionQueue; /* unidirectional channel from Secretary to Transport and delivery */
    
    /**
     * Creates a new secretary that handles ledger changes through the
     * provided scribe, sends messages through the provided transport and
     * delivers application messages to the provided delivery queue. <p>
     * 
     * @param scribe the scribe that handles ledger changes.
     * @param transport the transport to send protocol messages.
     * @param deliveryQueue the queue to deliver application messages. 
     */
    public Secretary(Scribe scribe, Transport transport, LinkedList deliveryQueue) {
        this.scribe = scribe;
        this.transport = transport;
        this.deliveryQueue = deliveryQueue;
        actionQueue = new LinkedList();
        flushedQueuesMonitor = new Boolean(true); /* any object */
        flushedChangeQueue = new LinkedList();
        flushedActionQueue = new LinkedList();
        Thread writer = new Thread(new IOWriter(), "Paxos I/O Thread");
        writer.setDaemon(true);
        writer.start();
    }
    
    /**
     * Returns the ledger currently held by this secretary. This ledger is
     * managed by the scribe of this secretary. <p>
     * 
     * @return the ledger currently held by this secretary.
     */
    public Ledger getLedger() {
        return scribe.getLedger();
    }
    
    /**
     * Returns the unique id of the transport used by this secretary. <p>
     * 
     * @return the unique id of the transport.
     */
    public ProcessId getId() {
        return transport.getId();
    }
    
    /**
     * Queue a protocol message multicast send, to be performed when the
     * secretary flushes the next batch of ledger changes. <p>
     * 
     * @param message the message to be sent.
     */
    public void queueMessage(Serializable message) {
        queueMessage(message, null);
    }
    
    /**
     * Queue a protocol message unicast send, to be performed when the
     * secretary flushes the next batch of ledger changes. <p>
     * 
     * @param message the message to be sent.
     * @param destination the destination.
     */
    public void queueMessage(Serializable message, ProcessId destination) {
        actionQueue.addLast(new SendMessageAction(message, destination));
    }
    
    /**
     * Queue a application message delivery, to be performed when the secretary
     * flushes the next batch of ledger changes. <p>
     * 
     * @param message the message to be delivered.
     */
    public void queueDelivery(Serializable message) {
        actionQueue.addLast(new DeliverMessageAction(message));
    }
    
    /**
     * Flushes the changes made to the underlying ledger. Once the changes
     * are completely flushed to stable storage the secretary dequeues and
     * performs all actions queued up to when they were flushed. <p>
     */
    public void flush() {
        synchronized (flushedQueuesMonitor) {
            for (Iterator i = actionQueue.iterator(); i.hasNext(); ) {
                flushedActionQueue.addLast(i.next());
            }
            actionQueue = new LinkedList();
            for (Iterator i = scribe.flushChanges().iterator(); i.hasNext(); ) {
                flushedChangeQueue.addLast(i.next());
            }
            flushedQueuesMonitor.notify();
        }
    }

    /**
     * Synchronously flushes the changes made to the underlying ledger and
     * immediately dequeues and performs all actions queued up to now. <p>
     * 
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     */
    public void synchronousFlush()
            throws TreplicaIOException, TreplicaSerializationException {
        sync(scribe.flushChanges(), actionQueue);
    }

    /**
     * Writes the provided changes through the scribe and executes
     * the provided actions. <p>
     * 
     * @param changes the changes to be written.
     * @param actions the actions to be performed.
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     */
    protected void sync(List changes, LinkedList actions)
            throws TreplicaIOException, TreplicaSerializationException {
        if (changes != null) {
            scribe.writeChanges(changes);
        }
        if (actions != null) {
            while (actions.size() > 0) {
                Action action = (Action) actions.removeFirst();
                action.execute();
            }
        }
    }
    
    /**
     * This class implements the I/O flushing thread of this secretary.
     * It waits for some work on the flushed queues and writes the flushed
     * ledger changes and executes the actions related to them. <p>
     */
    protected class IOWriter implements Runnable {
        public void run() {
            while (true) {
                try {
                    LinkedList changes = null;
                    LinkedList actions = null;
                    synchronized (flushedQueuesMonitor) {
                        if (flushedChangeQueue.size() == 0 && 
                            flushedActionQueue.size() == 0) {
                            try {
                                flushedQueuesMonitor.wait();
                            } catch (InterruptedException e) {
                            }
                        }
                        if (flushedChangeQueue.size() != 0) {
                            changes = flushedChangeQueue;
                            flushedChangeQueue = new LinkedList();
                        }
                        if (flushedActionQueue.size() != 0) {
                            actions = flushedActionQueue;
                            flushedActionQueue = new LinkedList();
                        }
                    }
                    sync(changes, actions);
                } catch (TreplicaException e) {
                    throw new RuntimeException(
                            "Exception in Secretary I/O thread. "
                            + "Thread stopped!", e);
                }
            }
        }
    }

    /**
     * This interface represents a queued action of the secretary. <p>
     */
    private interface Action {
        /**
         * Executes this action. <p> 
         * 
         * @throws TreplicaIOException if an I/O error occurs.
         * @throws TreplicaSerializationException if a serialization error occurs.
         */
        void execute() throws TreplicaIOException, TreplicaSerializationException;
    }
    
    /**
     * This class implements a send message action. <p>
     */
    private class SendMessageAction implements Action {
        
        private Serializable message;
        private ProcessId destination;
        
        protected SendMessageAction(Serializable message, ProcessId destination) {
            this.message = message;
            this.destination = destination;
        }
        
        public void execute()
                throws TreplicaIOException, TreplicaSerializationException {
            transport.sendMessage(message, destination);
        }
    }

    /**
     * This class implements a deliver message action. <p>
     */
    private class DeliverMessageAction implements Action {
        
        private Serializable message;
        
        protected DeliverMessageAction(Serializable message) {
            this.message = message;
        }
        
        public void execute()
                throws TreplicaIOException, TreplicaSerializationException {
            synchronized (deliveryQueue) {
                deliveryQueue.addLast(message);
                deliveryQueue.notify();
            }
        }
    }

}
