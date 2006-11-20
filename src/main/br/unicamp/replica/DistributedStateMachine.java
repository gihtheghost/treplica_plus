/*
 * Replica - A Replicated Objects Testbed
 *
 * Copyright © 2006 Gustavo Maciel Dias Vieira
 *
 * This file is part of Replica.
 *
 * Replica is free software; you can redistribute it and/or modify it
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

package br.unicamp.replica;

import java.io.Serializable;
import java.util.HashMap;

import br.unicamp.replica.jgroups.JGroupsPersistentQueue;

/**
 * This class implements a distributed state machine using a local,
 * deterministic state machine and a totally ordered, persistent message
 * queue primitive. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class DistributedStateMachine implements Runnable, PersistentStateHolder {

    private PersistentQueue _queue;
    private Serializable _stateMachine;
    private int _lastMessage;
    private HashMap _waiting;
    
    /**
     * Creates a new distributed state machine. If there isn't any previous
     * state available in the provided queue, the provided state machine will
     * be used. Otherwise, a state retrieved from the queue will be used
     * instead. So, it is important to always access the state machine
     * through the <code>getStateMachine()</code> method.
     *    
     * @param stateMachine the initial state machine.
     * @param queue the persistent queue.
     * @see DistributedStateMachine#getStateMachine()
     */
    public DistributedStateMachine(Serializable stateMachine, PersistentQueue queue) {
        _queue = queue;
        _stateMachine = stateMachine;
        _stateMachine = _queue.bind(this);
        _lastMessage = 0;
        _waiting = new HashMap();
        new Thread(this).start();
    }
    
    /**
     * Returns the local state machine. <p>
     * 
     * @return the local state machine.
     */
    public Serializable getStateMachine() {
        return _stateMachine;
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
     */
    public void execute(Command command) {
        HashMap message = new HashMap();
        message.put("command", command);
        Object monitor = createMonitor(message);
        synchronized (monitor) {
            _queue.sendMessage(message);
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
            synchronized (_stateMachine) {
                command.executeOn(_stateMachine);
            }
        } catch (Throwable t) {
            // Exception in command.
            t.printStackTrace();
            //t.printStackTrace();
            //_notificationExceptionCatcher.catchThis(t);
        }
    }

    /**
     * This class needs a thread executing this method to listen for messages
     * of the broadcast primitive. This thread is created by the constructor,
     * this method should not be called from clients of this class. <p>
     */
    public void run() {
        while (true) {
            HashMap message = (HashMap) _queue.receiveMessage();
            executeOrdered((Command) message.get("command"));
            Object monitor = destroyMonitor(message);
            if (monitor != null) {
                synchronized (monitor) {
                    monitor.notify();
                }
            }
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
        Integer counter = new Integer(_lastMessage++);
        Boolean monitor = new Boolean(true);
        _waiting.put(counter, monitor);
        message.put("counter", counter);
        message.put("id", _queue.getId());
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
        if (_queue.getId().equals(id)) {
            Object counter = message.get("counter");
            monitor = _waiting.get(counter);
            _waiting.remove(counter);
        }
        return monitor;
    }

    
    public static DistributedStateMachine createJGroupsDSM(
            Serializable stateMachine, String group) {
        return new DistributedStateMachine(stateMachine,
                                           new JGroupsPersistentQueue(group));
    }
}
