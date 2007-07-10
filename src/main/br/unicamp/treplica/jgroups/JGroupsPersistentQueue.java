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

package br.unicamp.treplica.jgroups;

import java.io.Serializable;

import org.jgroups.Channel;
import org.jgroups.ChannelException;
import org.jgroups.GetStateEvent;
import org.jgroups.JChannel;
import org.jgroups.Message;
import org.jgroups.SetStateEvent;
import org.jgroups.TimeoutException;
import org.jgroups.util.Util;

import br.unicamp.treplica.PersistentQueue;
import br.unicamp.treplica.PersistentStateHolder;
import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;

/**
 * This class implements a persistent queue using JGroups with a total order
 * stack. <p>
 * 
 * FIXME: Define a way to configure some JGroups parameters. 
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class JGroupsPersistentQueue implements PersistentQueue {

    private Channel channel;
    private PersistentStateHolder stateHolder;

    /**
     * Creates a new JGroups based persistent queue. <p>
     *    
     * @param group the name of the group to join.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public JGroupsPersistentQueue(String group) throws TreplicaIOException {
        stateHolder = null;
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
            channel = new JChannel(configuration);
            channel.setOpt(Channel.GET_STATE_EVENTS, new Boolean(true));
            channel.connect(group);
        } catch (ChannelException e) {
            throw new TreplicaIOException(e);
        }
    }

    
    /**
     * @see PersistentQueue#bind(PersistentStateHolder)
     */
    public Serializable bind(PersistentStateHolder holder)
            throws TreplicaIOException, TreplicaSerializationException {
        stateHolder = holder;
        try {
            if (channel.getState(null, 0)) {
                Object received = null;
                do {
                    received = channel.receive(0);
                } while (!(received instanceof SetStateEvent));
                return (Serializable) Util.objectFromByteBuffer(
                        ((SetStateEvent) received).getArg());
            }
            return  stateHolder.takeCheckpoint();
        } catch (ChannelException e) {
            throw new TreplicaIOException(e);
        } catch (TimeoutException e) {
            throw new RuntimeException("Unexpected exception.", e);
        } catch (Exception e) {
            throw new TreplicaSerializationException(e);
        }
    }
    
    /**
     * @see PersistentQueue#getId()
     */
    public ProcessId getId() {
        return new JGroupsProcessId(channel.getLocalAddress()); 
    }
    
    /**
     * @see PersistentQueue#sendMessage(Serializable)
     */
    public void sendMessage(Serializable message) throws TreplicaIOException {
        try {
            channel.send(new Message(null, null, message));
        } catch (ChannelException e) {
            throw new TreplicaIOException(e);
        }
    }

    /**
     * @see PersistentQueue#receiveMessage()
     */
    public Serializable receiveMessage() 
            throws TreplicaIOException, TreplicaSerializationException {
        Serializable message = null;
        while (message == null) {
            try {
                Object received = channel.receive(0);
                if (received instanceof Message) {
                    message = (Serializable) ((Message) received).getObject();
                } else if (received instanceof GetStateEvent) {
                    channel.returnState(Util.objectToByteBuffer(
                            stateHolder.takeCheckpoint()));
                } 
            } catch (ChannelException e) {
                throw new TreplicaIOException(e);
            } catch (TimeoutException e) {
                throw new RuntimeException("Unexpected exception.", e);
            } catch (Exception e) {
                throw new TreplicaSerializationException(e);
            }
        }
        return message;
    }

}
