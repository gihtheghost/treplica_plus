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

/**
 * This interface represents a generic persistent queue. A persistent queue
 * is an abstraction for a sequence of messages that are exchanged by all
 * clients sharing the same queue. It defines an order for the messages
 * and guarantees that all processes will see messages in this order.
 * Moreover, it assumes the clients are deterministic objects
 * that only change state whenever a message is received and only delivers a
 * message in the same state it was delivered in all other clients. As a
 * consequence of this behaviour, it can be used to make the client state
 * persistent. <p>
 */
public interface PersistentQueue {

    /**
     * Binds a client to this persistent queue. The client must provide a
     * state holder and must guarantee that:
     * <ul>
     *  <li>The state holder is able to take a meaningful checkpoint before
     *      bind returns.</li>
     *  <li>It will reset its state to the value returned by this method.</li>
     * </ul>
     * After these steps, the local state of the client will be consistent
     * with the next message received from the queue. <p>
     * 
     * @param stateHolder the holder of the deterministic state to be
     *        made persistent.
     * @return the state consistent with the next message received from the
     *         queue.
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     */
    Serializable bind(PersistentStateHolder stateHolder)
        throws TreplicaIOException, TreplicaSerializationException;
    
    /**
     * Returns the unique identifier of this client. This method can only be
     * called after the client is bound to this queue. <p>
     * 
     * @return the unique identifier of this client.
     */
    ProcessId getId();
   
    /**
     * Sends a message to all clients of the queue, including this client. <p>
     * 
     * @param message the message to be sent.
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     */
    void sendMessage(Serializable message)
        throws TreplicaIOException, TreplicaSerializationException;
    
    /**
     * Recieves the next message from the queue. <p>
     * 
     * @return the next message from the queue.
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     */
    Serializable receiveMessage()
        throws TreplicaIOException, TreplicaSerializationException;
}
