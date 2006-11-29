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

package br.unicamp.replica.jgroups;

import java.io.Serializable;

import org.jgroups.Channel;
import org.jgroups.ChannelException;
import org.jgroups.GetStateEvent;
import org.jgroups.JChannel;
import org.jgroups.Message;
import org.jgroups.SetStateEvent;
import org.jgroups.TimeoutException;
import org.jgroups.util.Util;

import br.unicamp.replica.PersistentQueue;
import br.unicamp.replica.PersistentStateHolder;
import br.unicamp.replica.ProcessId;
import br.unicamp.replica.ReplicaIOException;
import br.unicamp.replica.ReplicaSerializationException;

/**
 * This class implements a persistent queue using JGroups with a total order
 * stack. <p>
 * 
 * FIXME: Define a way to configure some JGroups parameters. 
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class JGroupsPersistentQueue implements PersistentQueue {

    private Channel _channel;
    private PersistentStateHolder _stateHolder;

    /**
     * Creates a new JGroups based persistent queue. <p>
     *    
     * @param group the name of the group to join.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    public JGroupsPersistentQueue(String group) throws ReplicaIOException {
        _stateHolder = null;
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
        try {
            _channel = new JChannel(configuration);
            _channel.setOpt(Channel.GET_STATE_EVENTS, new Boolean(true));
            _channel.connect(group);
        } catch (ChannelException e) {
            throw new ReplicaIOException(e);
        }
    }

    
    /**
     * @see PersistentQueue#bind(PersistentStateHolder)
     */
    public Serializable bind(PersistentStateHolder stateHolder)
            throws ReplicaIOException, ReplicaSerializationException {
        _stateHolder = stateHolder;
        try {
            if (_channel.getState(null, 0)) {
                Object received = null;
                do {
                    received = _channel.receive(0);
                } while (!(received instanceof SetStateEvent));
                return (Serializable) Util.objectFromByteBuffer(
                        ((SetStateEvent) received).getArg());
            }
            return  _stateHolder.takeCheckpoint();
        } catch (ChannelException e) {
            throw new ReplicaIOException(e);
        } catch (TimeoutException e) {
            throw new RuntimeException("Unexpected exception.", e);
        } catch (Exception e) {
            throw new ReplicaSerializationException(e);
        }
    }
    
    /**
     * @see PersistentQueue#getId()
     */
    public ProcessId getId() {
        return new JGroupsProcessId(_channel.getLocalAddress()); 
    }
    
    /**
     * @see PersistentQueue#sendMessage(Serializable)
     */
    public void sendMessage(Serializable message) throws ReplicaIOException {
        try {
            _channel.send(new Message(null, null, message));
        } catch (ChannelException e) {
            throw new ReplicaIOException(e);
        }
    }

    /**
     * @see PersistentQueue#receiveMessage()
     */
    public Serializable receiveMessage() 
            throws ReplicaIOException, ReplicaSerializationException {
        Serializable message = null;
        while (message == null) {
            try {
                Object received = _channel.receive(0);
                if (received instanceof Message) {
                    message = (Serializable) ((Message) received).getObject();
                } else if (received instanceof GetStateEvent) {
                    _channel.returnState(Util.objectToByteBuffer(
                            _stateHolder.takeCheckpoint()));
                } 
            } catch (ChannelException e) {
                throw new ReplicaIOException(e);
            } catch (TimeoutException e) {
                throw new RuntimeException("Unexpected exception.", e);
            } catch (Exception e) {
                throw new ReplicaSerializationException(e);
            }
        }
        return message;
    }

}
