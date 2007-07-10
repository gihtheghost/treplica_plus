/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License as published by the
 * Free Software Foundation; either version 2 of the License, or (at
 * your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public
 * License along with this program; if not, write to the
 * Free Software Foundation, Inc., 59 Temple Place - Suite 330,
 * Boston, MA 02111-1307, USA.
 */

package br.unicamp.treplica;

import java.io.Serializable;
import java.util.HashMap;

import br.unicamp.treplica.jgroups.JGroupsPersistentQueue;
import br.unicamp.treplica.paxos.PaxosPersistentQueue;

/**
 * This class implements a distributed state machine using a local,
 * deterministic state machine and a totally ordered, persistent message
 * queue primitive. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class DistributedStateMachine implements Runnable, PersistentStateHolder {

    private PersistentQueue queue;
    private Serializable stateMachine;
    private int lastMessage;
    private HashMap waiting;
    
    /**
     * Creates a new distributed state machine. If there isn't any previous
     * state available in the provided queue, the provided state machine will
     * be used. Otherwise, a state retrieved from the queue will be used
     * instead. So, it is important to always access the state machine
     * through the <code>getStateMachine()</code> method.
     *    
     * @param stateMachine the initial state machine.
     * @param queue the persistent queue.
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @see DistributedStateMachine#getStateMachine()
     */
    public DistributedStateMachine(Serializable stateMachine, PersistentQueue queue)
            throws TreplicaIOException, TreplicaSerializationException {
        this.queue = queue;
        this.stateMachine = stateMachine;
        this.stateMachine = this.queue.bind(this);
        lastMessage = 0;
        waiting = new HashMap();
        Thread receiver = new Thread(this);
        receiver.setDaemon(true);
        receiver.start();
    }
    
    /**
     * Returns the local state machine. <p>
     * 
     * @return the local state machine.
     */
    public Serializable getStateMachine() {
        return stateMachine;
    }
    
    /**
     * This implementation returns the local state machine. <p>
     * 
     * @see PersistentStateHolder#takeCheckpoint()
     */
    public Serializable takeCheckpoint() {
        return getStateMachine();
    }

    /**
     * Executes a command in the distributed state machine. <p>
     * 
     * @param command the command to be executed.
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     */
    public void execute(Command command)
            throws TreplicaIOException, TreplicaSerializationException {
        HashMap message = new HashMap();
        message.put("command", command);
        Object monitor = createMonitor(message);
        synchronized (monitor) {
            queue.sendMessage(message);
            try {
                // Message sends are asynchronous, but commands are
                // synchronous. This thread will sleep now to be woke up
                // when the message is asynchronously delivered.
                monitor.wait();
            } catch (InterruptedException e) {
            }
        }
    }
    
    /**
     * Executes an already ordered command in the local state machine. <p>
     * 
     * @param command the command to be executed.
     */
    private void executeOrdered(Command command) {
        try {
            synchronized (stateMachine) {
                command.executeOn(stateMachine);
            }
        } catch (Throwable t) {
            // FIXME: Catch and route exception to original caller.
            t.printStackTrace();
        }
    }

    /**
     * This class needs a thread executing this method to listen for messages
     * of the broadcast primitive. This thread is created by the constructor,
     * this method should not be called from clients of this class. <p>
     */
    public void run() {
        try {
            while (true) {
                HashMap message = (HashMap) queue.receiveMessage();
                executeOrdered((Command) message.get("command"));
                Object monitor = destroyMonitor(message);
                if (monitor != null) {
                    synchronized (monitor) {
                        monitor.notify();
                    }
                }
            }
        } catch (TreplicaException e) {
            throw new RuntimeException("Exception in message receiver thread. "
                                       + "Thread stopped!", e);
        }
    }
    
    /**
     * Creates and registers a monitor to aid the syncronization of the
     * sending and receiving threads of a message. <p>
     * 
     * @param message the message to be sent.
     * @return the created monitor.
     */
    private Object createMonitor(HashMap message) {
        Integer counter = new Integer(lastMessage++);
        Boolean monitor = new Boolean(true);
        waiting.put(counter, monitor);
        message.put("counter", counter);
        message.put("id", queue.getId());
        return monitor;
    }

    /**
     * Finds and de-registers a monitor to aid the syncronization of the
     * sending and receiving threads of a message. <p>
     * 
     * @param message the message received.
     * @return the previously registered monitor.
     */
    private Object destroyMonitor(HashMap message) {
        Object monitor = null;
        Object id = message.get("id");
        if (queue.getId().equals(id)) {
            Object counter = message.get("counter");
            monitor = waiting.get(counter);
            waiting.remove(counter);
        }
        return monitor;
    }

    
    public static DistributedStateMachine createJGroupsDSM(
            Serializable stateMachine, String group)
            throws TreplicaIOException, TreplicaSerializationException {
        return new DistributedStateMachine(stateMachine,
            new JGroupsPersistentQueue(group));
    }
    
    public static DistributedStateMachine createPaxosDSM(
            Serializable stateMachine, int roundtrip, int maxProcesses, boolean fast)
            throws TreplicaIOException, TreplicaSerializationException {
        return new DistributedStateMachine(stateMachine,
            new PaxosPersistentQueue(roundtrip, maxProcesses, fast));
    }

}
