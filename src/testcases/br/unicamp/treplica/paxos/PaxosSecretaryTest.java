/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Gustavo Maciel Dias Vieira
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

package br.unicamp.treplica.paxos;

import java.util.LinkedList;

import junit.framework.TestCase;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.common.TestProcessId;
import br.unicamp.treplica.common.TestTransport;

public class PaxosSecretaryTest extends TestCase {

    protected void setUp() {
    }

    public void testMessages() throws TreplicaException {
        TestTransport t = new TestTransport();
        LinkedList q = new LinkedList();
        Secretary s = new Secretary(t, q);
        
        s.queueMessage("hello1");
        s.queueMessage("hello2", new TestProcessId(2));
        assertNull(t.popMemory());
        s.flush(null);
        assertEquals("hello1", t.popMemory().getPayload());
        assertEquals("hello2", t.popMemory().getPayload());
        assertNull(t.popMemory());
    }
    
    public void testDeliveries() throws TreplicaException {
        TestTransport t = new TestTransport();
        LinkedList q = new LinkedList();
        Secretary s = new Secretary(t, q);
        
        s.queueDelivery("hello1");
        s.queueDelivery("hello2");
        assertNull(q.peekFirst());
        s.flush(null);
        assertEquals("hello1", q.removeFirst());
        assertEquals("hello2", q.removeFirst());
        assertNull(q.peekFirst());
    }

    public void testMixed() throws TreplicaException {
        TestTransport t = new TestTransport();
        LinkedList q = new LinkedList();
        Secretary s = new Secretary(t, q);
        
        s.queueMessage("send");
        s.queueDelivery("delivery");
        assertNull(t.popMemory());
        assertNull(q.peekFirst());
        s.flush(null);
        assertEquals("send", t.popMemory().getPayload());
        assertEquals("delivery", q.removeFirst());
    }
    
}
