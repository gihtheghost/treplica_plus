/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package br.unicamp.treplica.common;

import java.io.Serializable;
import java.util.LinkedList;
import java.util.List;
import java.util.NoSuchElementException;

import br.unicamp.treplica.ProcessId;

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
        if (messages.size() == 0) {
            try {
                this.wait(timeout);
            } catch (InterruptedException e) {
            }
        }
        if (messages.size() == 0) {
            return null; /* Timeout */
        }
        return (Message) messages.removeFirst();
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
        if (destination == null || getId().equals(destination)) {
            Message m = new TestMessage(message, getId(), destination);
            messages.addLast(m);
            memory.addLast(m);
            this.notify();
        }
    }

    public synchronized Message popMessage() {
        try {
            return (Message) messages.removeFirst();
        } catch (NoSuchElementException e) {
            return null;
        }
    }

    public synchronized List getMemory() {
        return (List) memory.clone();
    }
    
}
