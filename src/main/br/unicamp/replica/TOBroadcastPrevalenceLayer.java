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

public class TOBroadcastPrevalenceLayer implements Runnable {

    private Channel _channel;
    
    private Object _root;
    
    private int _lastMessage;
    
    private HashMap _waiting;
    
    public TOBroadcastPrevalenceLayer(Object root, String group) {
        try {
            String configuration =
                "UDP(mcast_addr=228.1.2.3;mcast_port=45566;ip_ttl=32):" +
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
                _root = 
                    Util.objectFromByteBuffer(((SetStateEvent) message).getArg());
            } else {
                _root = root;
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
    
    public Object getRoot() {
        return _root;
    }
    
    public void execute(Transaction transaction) {
        try {
            Message message =
                new Message(null, null, (Serializable) transaction);
            Object monitor = createMonitor(message);
            synchronized (monitor) {
                _channel.send(message);
                try {
                    // Message sends are asynchronous, but transactions are
                    // synchronous. This thread will sleep now to be woke up
                    // when the message is asynchronously delivered.
                    monitor.wait();
                } catch (InterruptedException e) {
                }
            }
        } catch (ChannelException e) {
            throw new RuntimeException(e);
        }
    }
    
    private void executeOrdered(Transaction transaction) {
        try {
            synchronized (_root) {
                transaction.executeOn(_root);
            }
        } catch (Throwable t) {
            // Exception in transaction.
            System.out.println(t);
            //t.printStackTrace();
            //_notificationExceptionCatcher.catchThis(t);
        }
    }

    public void run() {
        while (true) {
            Object received;
            try {
                received = _channel.receive(0);
                if (received instanceof Message) {
                    Message message = (Message) received;
                    executeOrdered((Transaction) message.getObject());
                    if (message.getSrc().equals(_channel.getLocalAddress())) {
                        Object monitor = destroyMonitor(message);
                        synchronized (monitor) {
                            monitor.notify();
                        }
                    }
                } else if (received instanceof GetStateEvent) {
                    synchronized (_root) {
                        _channel.returnState(Util.objectToByteBuffer(_root));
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
    
    private Object createMonitor(Message message) {
        Integer key = new Integer(_lastMessage++);
        Boolean monitor = new Boolean(true);
        _waiting.put(key, monitor);
        message.putHeader("ID", new MessageID(key.intValue()));
        return monitor;
    }

    private Object destroyMonitor(Message message) {
        Integer key =
            new Integer(((MessageID) message.getHeader("ID")).getId());
        Boolean monitor = (Boolean) _waiting.get(key);
        _waiting.remove(key);
        return monitor;
    }
}
