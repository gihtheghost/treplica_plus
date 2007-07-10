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
import java.util.LinkedList;
import java.util.List;
import java.util.NoSuchElementException;

import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.common.Message;
import br.unicamp.treplica.common.Transport;

/**
 * This class implements a test transport. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class TestTransport implements Transport {

    LinkedList messages;
    LinkedList memory;
    TestProcessId id;
    
    public TestTransport() {
        messages = new LinkedList();
        memory = new LinkedList();
        id = new TestProcessId(10);
    }

    public ProcessId getId() {
        return id;
    }
    
    /**
     * @see Transport#receiveMessage()
     */
    public synchronized Message receiveMessage() {
        return receiveMessage(0);
    }
    
    /**
     * @see Transport#receiveMessage(int)
     */
    public synchronized Message receiveMessage(int timeout) {
        try {
            return (Message) messages.removeFirst();
        } catch (NoSuchElementException e) {
            return null;
        }
    }
    
    /**
     * @see Transport#sendMessage(Serializable)
     */
    public synchronized void sendMessage(Serializable message) {
        sendMessage(message, null);
    }
    
    /**
     * @see Transport#sendMessage(Serializable, ProcessId)
     */
    public synchronized void sendMessage(Serializable message, ProcessId destination) {
        Message m = new TestMessage(message, getId(), destination);
        messages.addLast(m);
        memory.addLast(m);
    }

    public List getMemory() {
        return memory;
    }
    
    public synchronized void injectMessage(Message message) {
        messages.addLast(message);
    }
    
}
