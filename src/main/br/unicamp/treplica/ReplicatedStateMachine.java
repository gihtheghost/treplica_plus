/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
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

package br.unicamp.treplica;

import java.io.Serializable;
import java.util.HashMap;

import br.unicamp.treplica.common.UDPTransport;
import br.unicamp.treplica.jgroups.JGroupsPersistentQueue;
import br.unicamp.treplica.paxos.PaxosPersistentQueue;

/**
 * This class implements a replicated state machine using a local,
 * deterministic state machine and a totally ordered, persistent message
 * queue primitive. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class ReplicatedStateMachine implements Runnable, PersistentStateHolder {

    private PersistentQueue queue;
    private Serializable stateMachine;
    private int lastMessage;
    private HashMap waiting;
    
    /**
     * Creates a new replicated state machine. If there isn't any previous
     * state available in the provided queue, the provided state machine will
     * be used. Otherwise, a state retrieved from the queue will be used
     * instead. So, it is important to always access the state machine
     * through the <code>getStateMachine()</code> method.
     *    
     * @param stateMachine the initial state machine.
     * @param queue the persistent queue.
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @see ReplicatedStateMachine#getStateMachine()
     */
    public ReplicatedStateMachine(Serializable stateMachine, PersistentQueue queue)
            throws TreplicaIOException, TreplicaSerializationException {
        this.queue = queue;
        this.stateMachine = stateMachine;
        this.stateMachine = this.queue.bind(this);
        lastMessage = 0;
        waiting = new HashMap();
        Thread receiver = 
            new Thread(this, "ReplicatedStateMachine Receiver Thread");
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
     * Executes a command in the replicated state machine. <p>
     * 
     * @param command the command to be executed.
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     */
    public void execute(Command command)
            throws TreplicaIOException, TreplicaSerializationException {
        int counter;
        Object monitor;
        synchronized (this) {
            counter = lastMessage++;
            monitor = createMonitor(counter);
        }
        RSMMessage message = new RSMMessage(command, queue.getId(), counter);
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
                RSMMessage message = (RSMMessage) queue.receiveMessage();
                executeOrdered(message.getCommand());
                if (queue.getId().equals(message.getId())) {
                    Object monitor;
                    synchronized (this) {
                        monitor = destroyMonitor(message.getCounter());
                    }
                    if (monitor != null) {
                        synchronized (monitor) {
                            monitor.notify();
                        }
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
     * @param counter the message counter.
     * @return the created monitor.
     */
    private Object createMonitor(int counter) {
        Boolean monitor = new Boolean(true);
        waiting.put(new Integer(counter), monitor);
        return monitor;
    }

    /**
     * Finds and de-registers a monitor to aid the syncronization of the
     * sending and receiving threads of a message. <p>
     * 
     * @param counter the message counter.
     * @return the previously registered monitor.
     */
    private Object destroyMonitor(int counter) {
        Object monitor = waiting.remove(new Integer(counter));
        return monitor;
    }

    public static ReplicatedStateMachine createJGroupsRSM(
            Serializable stateMachine, String group)
            throws TreplicaIOException, TreplicaSerializationException {
        return new ReplicatedStateMachine(stateMachine,
            new JGroupsPersistentQueue(group));
    }
    
    public static ReplicatedStateMachine createPaxosRSM(
            Serializable stateMachine, int roundtrip, int maxProcesses, boolean fast)
            throws TreplicaIOException, TreplicaSerializationException {
        return new ReplicatedStateMachine(stateMachine,
            new PaxosPersistentQueue(roundtrip, maxProcesses, fast, new UDPTransport()));
    }

}
