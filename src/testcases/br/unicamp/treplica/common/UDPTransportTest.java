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

import java.net.InetAddress;
import java.net.UnknownHostException;

import junit.framework.TestCase;
import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.common.Message;
import br.unicamp.treplica.common.UDPProcessId;
import br.unicamp.treplica.common.UDPTransport;

public class UDPTransportTest extends TestCase {

    protected void setUp() {
    }

    public void testProcessId() throws UnknownHostException {
        UDPProcessId id1
            = new UDPProcessId(InetAddress.getByName("127.0.0.1"), 23);
        UDPProcessId id2
            = new UDPProcessId(InetAddress.getByName("127.0.0.1"), 5);
        UDPProcessId id3
            = new UDPProcessId(InetAddress.getByName("127.0.1.0"), 23);
        UDPProcessId id4
            = new UDPProcessId(InetAddress.getByName("127.0.0.1"), 23);
        
        assertEquals(InetAddress.getByName("127.0.0.1"), id1.getAddress());
        assertEquals(23, id1.getPort());
        assertTrue(id1.equals(id4));
        assertTrue(id1.hashCode() == id4.hashCode());
        assertFalse(id1.equals(id2));
        assertFalse(id1.hashCode() == id2.hashCode());
        assertFalse(id1.equals(id3));
        assertFalse(id1.hashCode() == id3.hashCode());
        assertEquals(0, id1.compareTo(id4));
        assertTrue(id1.compareTo(id2) > 0);
        assertTrue(id1.compareTo(id3) < 0);
    }
    
    public void testUnicast() throws TreplicaException {
        UDPTransport t1 = new UDPTransport();
        UDPTransport t2 = new UDPTransport();
        
        ProcessId id1 = t1.getId();
        ProcessId id2 = t2.getId();
        assertFalse(id1.equals(id2));
        
        t1.sendMessage(new Integer(1), id2);
        Message m = t2.receiveMessage();
        assertNotNull(m);
        assertEquals(id1, m.getSender());
        assertEquals(id2, m.getReceiver());
    }
    
    public void testMulticast() throws TreplicaException {
        UDPTransport t1 = new UDPTransport();
        UDPTransport t2 = new UDPTransport();
        UDPTransport t3 = new UDPTransport();
        ProcessId id1 = t1.getId();
        ProcessId id2 = t2.getId();

        t1.sendMessage(new Integer(2));
        Message m = t2.receiveMessage();
        assertNotNull(m);
        assertEquals(id1, m.getSender());
        assertFalse(id2.equals(m.getReceiver()));
        m = t1.receiveMessage();
        assertNotNull(m);
        assertEquals(new Integer(2), m.getPayload());
        m = t3.receiveMessage();
        assertNotNull(m);
    }
    
    public void testAdressing() throws TreplicaException {
        UDPTransport t1 = new UDPTransport();
        UDPTransport t2 = new UDPTransport();
        t1.sendMessage(new Integer(1));
        Message m = t2.receiveMessage();
        t2.sendMessage(new Integer(3), m.getSender());
        m = t1.receiveMessage();
        assertNotNull(m);
        Message m2 = t1.receiveMessage();
        assertNotNull(m2);
        assertTrue(t2.getId().equals(m.getSender())
                   || t2.getId().equals(m2.getSender()));
    }
    
    public void testTimeout() throws TreplicaIOException {
        UDPTransport t1 = new UDPTransport();
        new Thread(new TimedSender(t1, 100)).start();
        Message m = t1.receiveMessage(20);
        assertNull(m);
        m = t1.receiveMessage(200);
        assertNotNull(m);
    }
    
    public void testConcurrency() throws TreplicaIOException {
        UDPTransport t1 = new UDPTransport();
        new Thread(new TimedSender(t1, 100)).start();
        Message m = t1.receiveMessage();
        assertNotNull(m);
    }
    
    public void testConstructor() throws TreplicaException {
        UDPTransport t1 = new UDPTransport("225.0.0.1", 6667);
        t1.sendMessage(new Integer(5));
        Message m = t1.receiveMessage();
        assertNotNull(m);
        assertEquals(new Integer(5), m.getPayload());
    }

    private class TimedSender implements Runnable {

        private UDPTransport transport;
        private int timeout;

        protected TimedSender(UDPTransport transport, int timeout) {
            this.transport = transport;
            this.timeout = timeout;
        }

        public void run() {
            try {
                Thread.sleep(timeout);
                transport.sendMessage(new Integer(4));
            } catch (Exception e) {
            }
        }
    }

}
