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

package br.unicamp.replica.paxos;

import java.io.Serializable;

import br.unicamp.replica.PersistentQueue;
import br.unicamp.replica.PersistentStateHolder;
import br.unicamp.replica.ProcessId;
import br.unicamp.replica.ReplicaIOException;
import br.unicamp.replica.ReplicaSerializationException;

/**
 * This class implements a persistent queue... <p>
 * 
 * Due to leader crashes, it may be possible for the same message to be
 * ordered two or more times. We must check if a message was delivered
 * before. (The companion task to retransmission.)
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class PaxosPersistentQueue implements PersistentQueue {

    public static final Integer FIELD_TYPE = new Integer(0);

    public static final Integer TYPE_LEADER = new Integer(0);

    public PaxosPersistentQueue() {
    }

    
    /**
     * @see PersistentQueue#bind(PersistentStateHolder)
     */
    public Serializable bind(PersistentStateHolder holder)
            throws ReplicaIOException, ReplicaSerializationException {
        return null;
    }
    
    /**
     * @see PersistentQueue#getId()
     */
    public ProcessId getId() {
        return null; 
    }
    
    /**
     * @see PersistentQueue#sendMessage(Serializable)
     */
    public void sendMessage(Serializable message) {
    }

    /**
     * @see PersistentQueue#receiveMessage()
     */
    public Serializable receiveMessage() 
            throws ReplicaIOException, ReplicaSerializationException {
        return null;
    }

}
