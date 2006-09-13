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

import org.jgroups.Channel;
import org.jgroups.ChannelException;
import org.jgroups.GetStateEvent;
import org.jgroups.JChannel;
import org.jgroups.Message;
import org.jgroups.SetStateEvent;
import org.jgroups.TimeoutException;
import org.jgroups.util.Util;

/**
 * This class implements a distributed state machine using a local,
 * deterministic state machine and a command broadcast primitive. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class DistributedStateMachine implements Runnable {

    private Channel _channel;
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
     * @param group
     * @see DistributedStateMachine#getStateMachine()
     */
    public DistributedStateMachine(Object stateMachine, String group) {
        try {
            String configuration =
                "UDP(bind_addr=10.23.23.1;mcast_addr=228.1.2.3;mcast_port=45566;ip_ttl=32):" +
                "PING(timeout=3000;num_initial_members=6):" +
                "FD(timeout=3000):" +
                "VERIFY_SUSPECT(timeout=1500):" +
                "pbcast.NAKACK(gc_lag=10;retransmit_timeout=600,1200,2400,4800):" +
                "UNICAST(timeout=600,1200,2400,4800):" +
                "pbcast.STABLE(desired_avg_gossip=10000):"+
                "FRAG:" +
                "pbcast.GMS(join_timeout=5000;join_retry_timeout=2000;" +
                           "shun=true;print_local_addr=true):" +
                "pbcast.STATE_TRANSFER";
            _channel = new JChannel(configuration);
            _channel.setOpt(Channel.GET_STATE_EVENTS, new Boolean(true));
            _channel.connect(group);

            if (_channel.getState(null, 0)) {
                Object message = null;
                do {
                    message = _channel.receive(0);
                } while (!(message instanceof SetStateEvent));
                _stateMachine = 
                    Util.objectFromByteBuffer(((SetStateEvent) message).getArg());
            } else {
                _stateMachine = stateMachine;
            }
            
            _lastMessage = 0;
            _waiting = new HashMap();
            new Thread(this).start();
            
        } catch (ChannelException e) {
            throw new RuntimeException(e);
        } catch (TimeoutException e) {
            throw new RuntimeException(e);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
    
    /**
     * Returns the local state machine. <p>
     * 
     * @return the local state machine.
     */
    public Object getStateMachine() {
        return _stateMachine;
    }
    
    /**
     * Executes a command in the distributed state machine. <p>
     * 
     * @param command the command to be executed.
     */
    public void execute(Command command) {
        try {
            System.out.println("Execute: Will execute.");
            Message message =
                new Message(null, null, (Serializable) command);
            Object monitor = createMonitor(message);
            System.out.println("Execute: Created monitor");
            synchronized (monitor) {
                _channel.send(message);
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
        } catch (ChannelException e) {
            throw new RuntimeException(e);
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
            Object received;
            try {
                received = _channel.receive(0);
                System.out.println("Run: Received message.");
                if (received instanceof Message) {
                    Message message = (Message) received;
                    executeOrdered((Command) message.getObject());
                    System.out.println("Run: Executed command message.");
                    System.out.println("Run: Will discover local monitor.");
                    if (message.getSrc().equals(_channel.getLocalAddress())) {
                        Object monitor = destroyMonitor(message);
                        System.out.println("Run: Local monitor discovered.");
                        synchronized (monitor) {
                            monitor.notify();
                            System.out.println("Run: Monitor notified.");
                        }
                    }
                } else if (received instanceof GetStateEvent) {
                    synchronized (_stateMachine) {
                        _channel.returnState(Util.objectToByteBuffer(_stateMachine));
                    }
                } 
            } catch (ChannelException e) {
                throw new RuntimeException(e);
            } catch (TimeoutException e) {
                throw new RuntimeException(e);
            } catch (Exception e) {
                throw new RuntimeException(e);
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
    private Object createMonitor(Message message) {
        Integer key = new Integer(_lastMessage++);
        Boolean monitor = new Boolean(true);
        _waiting.put(key, monitor);
        message.putHeader("ID", new MessageID(key.intValue()));
        return monitor;
    }

    /**
     * Finds and de-registers a monitor to aid the syncronization of the
     * sending and receiving threads of a message. <p>
     * 
     * @param message the message received.
     * @return the previously registered monitor.
     */
    private Object destroyMonitor(Message message) {
        Integer key =
            new Integer(((MessageID) message.getHeader("ID")).getId());
        Boolean monitor = (Boolean) _waiting.get(key);
        _waiting.remove(key);
        return monitor;
    }
}
