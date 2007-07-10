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
import br.unicamp.treplica.common.Message;

/**
 * This class implements a test message. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class TestMessage implements Message {

    private Serializable payload;
    private ProcessId sender;
    private ProcessId receiver;
    
    public TestMessage(Serializable payload, ProcessId sender,
                       ProcessId receiver) {
        this.payload = payload;
        this.sender = sender;
        this.receiver = receiver;
    }
    
    public Serializable getPayload() {
        return payload;
    }
    
    public ProcessId getSender() {
        return sender;
    }

    public ProcessId getReceiver() {
        return receiver;
    }
    
}
