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

package br.unicamp.treplica.common;

import java.io.Serializable;

import br.unicamp.treplica.ProcessId;

/**
 * This class implements a UDP message. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class UDPMessage implements Message {

    private Serializable payload;
    private UDPProcessId sender;
    private UDPProcessId receiver;
    
    /**
     * Creates a new UDP message. <p>
     * 
     * @param payload the payload of this message.
     * @param sender the id of the socket sending this message.
     * @param receiver the id of the socket receiving this message. 
     */
    public UDPMessage(Serializable payload, UDPProcessId sender,
                      UDPProcessId receiver) {
        this.payload = payload;
        this.sender = sender;
        this.receiver = receiver;
    }
    
    /**
     * @see Message#getPayload()
     */
    public Serializable getPayload() {
        return payload;
    }
    
    /**
     * @see Message#getSender()
     */
    public ProcessId getSender() {
        return sender;
    }

    /**
     * @see Message#getReceiver()
     */
    public ProcessId getReceiver() {
        return receiver;
    }
    
}
