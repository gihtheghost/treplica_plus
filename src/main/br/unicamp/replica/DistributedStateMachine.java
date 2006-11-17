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
 * deterministic state machine and a command broadcast primitive. <p>
 * 
 * FIXME: Check if concurrency is still sane.
 * FIXME: Revise documentation.
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class DistributedStateMachine implements Runnable, PersistentStateHolder {

    private PersistentQueue _queue;
    private Object _stateMachine;
    private int _lastMessage;
    private HashMap _waiting;
    
    /**
     * Creates a new distributed state machine. If the broadcast primitive
     * isn't persistent or if there isn't any distributed state available,
     * the provided state machine will be used. Otherwise, a distributed
     * state will be used instead. So, it is important to always access the
     * state machine through the <code>getStateMachine()</code> method.
     *    
     * @param stateMachine the initial state machine.
     * @param queue
     * @see DistributedStateMachine#getStateMachine()
     */
    public DistributedStateMachine(Object stateMachine, PersistentQueue queue) {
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
    public Object getStateMachine() {
        return _stateMachine;
    }
    
    public Serializable takeCheckpoint() {
        return (Serializable) getStateMachine();
    }

    /**
     * Executes a command in the distributed state machine. <p>
     * 
     * @param command the command to be executed.
     */
    public void execute(Command command) {
        System.out.println("Execute: Will execute.");
        HashMap message = new HashMap();
        message.put("command", command);
        Object monitor = createMonitor(message);
        System.out.println("Execute: Created monitor");
        synchronized (monitor) {
            _queue.sendMessage(message);
            System.out.println("Execute: Sent message. Waiting....");
            try {
                // Message sends are asynchronous, but commands are
                // synchronous. This thread will sleep now to be woke up
                // when the message is asynchronously delivered.
                monitor.wait();
            } catch (InterruptedException e) {
            }
            System.out.println("Execute: Monitor woke up.");
        }
    }
    
    /**
     * Executes a command in the local state machine. <p>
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
            System.out.println("Run: Received message.");
            executeOrdered((Command) message.get("command"));
            System.out.println("Run: Executed command message.");
            System.out.println("Run: Will discover local monitor.");
            Object monitor = destroyMonitor(message);
            if (monitor != null) {
                System.out.println("Run: Local monitor discovered.");
                synchronized (monitor) {
                    monitor.notify();
                    System.out.println("Run: Monitor notified.");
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

    
    public static DistributedStateMachine createJGroupsDSM(Object stateMachine,
                String group) {
        return new DistributedStateMachine(stateMachine,
                                           new JGroupsPersistentQueue(group));
    }
}
