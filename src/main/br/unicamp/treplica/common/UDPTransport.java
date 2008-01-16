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

package br.unicamp.treplica.common;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.MulticastSocket;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.util.Enumeration;
import java.util.LinkedList;
import java.util.Random;

import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;

/**
 * This class implements a UDP multicast transport. It allows to send and
 * receive multicast and unicast messages. Unicast addressing is done using
 * the process id object returned by <code>getId()</code>. <p>
 * 
 * This class needs a functional UDP multicast route to work. Multicast routing
 * is no different than unicast routing: packets are routed accordingly to the
 * routes netmasks and the multicast IP. As it is very uncommon to have explicit
 * multicast routes, multicast packets will be usually routed to the default
 * gateway subnet. For hosts with only one interface, it is necessary that this
 * subnet delivers multicast packets correctly (not firewalled). If the host has
 * two or more interfaces and the default gateway subnet isn't suitable for
 * multicast, an explicit route for multicast traffic must be created pointing
 * to a suitable subnet. For example, in Linux a route could be set with this
 * command: <p>
 * <code>   route add -net 224.0.0.0/4 eth0</code> <p>
 * 
 * FIXME: Messages must be smaller than the size limit for UDP packets (64KB).
 *        Sender will fail with "IOException: Message too long" if this limit
 *        is reached. Implement message fragmentation. <p>
 * FIXME: Receive queue is unbounded. Establish a maximum size for the receive
 *        queue. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class UDPTransport implements Transport {

    protected static int MAX_UDP_SIZE = 65536;
    private static String DEFAULT_MULT_IP = "225.0.0.0";
    private static int DEFAULT_MULT_PORT = 6666;
    
    private String mIP;
    private int mPort;
    private ByteArrayOutputStream outBuffer;
    private DatagramSocket uSocket;
    private MulticastSocket mSocket;
    private UDPProcessId id;
    protected LinkedList messageQueue;

    
    /**
     * Creates a new UDP transport with a default multicast IP and port. <p>
     * 
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public UDPTransport() throws TreplicaIOException {
        this(DEFAULT_MULT_IP, DEFAULT_MULT_PORT);
    }

    /**
     * Creates a new UDP transport with provided multicast IP and port. <p>
     * 
     * @param address the multicast ip address.
     * @param port the multicast port.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public UDPTransport(String address, int port) throws TreplicaIOException {
        try {
            mIP = address;
            mPort = port;
            outBuffer = new ByteArrayOutputStream();
            uSocket = new DatagramSocket();
            mSocket = new MulticastSocket(mPort);
            mSocket.joinGroup(InetAddress.getByName(mIP));
            id = discoverTransportId();
            messageQueue = new LinkedList();
            Thread t = new Thread(new Receiver(uSocket, id),
                                  "UDPTransport Unicast Receiver Thread");
            t.setDaemon(true);
            t.start();
            t = new Thread(new Receiver(mSocket, null), 
                           "UDPTransport Multicast Receiver Thread");
            t.setDaemon(true);
            t.start();
        } catch (IOException e) {
            throw new TreplicaIOException(e);
        }
    }

    /* (non-Javadoc)
     * @see Transport#getId()
     */
    public ProcessId getId() {
        return id;
    }
    
    /* (non-Javadoc)
     * @see Transport#receiveMessage()
     */
    public Message receiveMessage() {
        return receiveMessage(0);
    }
    
    /* (non-Javadoc)
     * @see Transport#receiveMessage(int)
     */
    public Message receiveMessage(int timeout) {
        synchronized (messageQueue) {
            if (messageQueue.size() == 0) {
                try {
                    messageQueue.wait(timeout);
                } catch (InterruptedException e) {
                }
            }
            if (messageQueue.size() == 0) {
                return null; /* Timeout */
            }
            return (Message) messageQueue.removeFirst();
        }
    }
    
    /* (non-Javadoc)
     * @see Transport#sendMessage(Serializable)
     */
    public void sendMessage(Serializable message) 
            throws TreplicaIOException, TreplicaSerializationException {
        sendMessage(message, null);
    }
    
    /* (non-Javadoc)
     * @see Transport#sendMessage(Serializable, ProcessId)
     */
    public void sendMessage(Serializable message, ProcessId destination)
            throws TreplicaIOException, TreplicaSerializationException {
        try {
            byte[] buffer = marshall(message); 
            DatagramPacket packet;
            if (destination == null) {
                packet = new DatagramPacket(buffer, buffer.length,
                        InetAddress.getByName(mIP), mPort);
            } else {
                UDPProcessId destId = (UDPProcessId) destination;
                packet = new DatagramPacket(buffer, buffer.length,
                        InetAddress.getByAddress(destId.getAddress()),
                        destId.getPort());
            }
            uSocket.send(packet);
        } catch (IOException e) {
            throw new TreplicaIOException(e);
        }
    }
    
    /**
     * Marshalls a serializable object into a byte array. <p>
     * 
     * @param o the object to the marshalled.
     * @return a newly allocated byte array containing the marshalled object. 
     * @throws TreplicaSerializationException if a serialization error occurs.
     */
    protected byte[] marshall(Serializable o) throws TreplicaSerializationException {
        synchronized (outBuffer) {
            outBuffer.reset();
            try {
                ObjectOutputStream out = new ObjectOutputStream(outBuffer);
                out.writeObject(o);
            } catch (IOException e) {
                throw new TreplicaSerializationException(e);
            }
            return outBuffer.toByteArray();
        }
    }
    
    /**
     * Unmarshalls a serializable object from a byte array. <p>
     * 
     * @param buffer the byte array.
     * @param length the number of bytes in the array to be unmarshalled.
     * @return the unmarshalled object. 
     * @throws TreplicaSerializationException if a serialization error occurs.
     */
    protected Serializable unmarshall(byte[] buffer, int length)
            throws TreplicaSerializationException {
        try {
            ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(buffer, 0, length));
            return (Serializable) in.readObject();
        } catch (ClassNotFoundException e) {
            throw new TreplicaSerializationException(e);
        } catch (IOException e) {
            throw new TreplicaSerializationException(e);
        }
    }
    
    /**
     * This class implements a message receiver for a UDP socket. It listens
     * to messages, receives them, unmarshalls the payload, and put then
     * in the receive queue. <p>
     */
    private class Receiver implements Runnable {

        private DatagramSocket socket;
        private UDPProcessId receiver;

        protected Receiver(DatagramSocket socket, UDPProcessId receiver) {
            this.socket = socket;
            this.receiver = receiver;
        }

        public void run() {
            byte[] receiveBuffer = new byte[MAX_UDP_SIZE];
            DatagramPacket receivePacket =
                new DatagramPacket(receiveBuffer, receiveBuffer.length);
            while (true) {
                try {
                    socket.receive(receivePacket);
                    UDPMessage message = new UDPMessage(
                        unmarshall(receivePacket.getData(), 
                                   receivePacket.getLength()),
                        new UDPProcessId(receivePacket.getAddress().getAddress(),
                                         receivePacket.getPort()),
                        receiver);
                    synchronized (messageQueue) {
                        messageQueue.addLast(message);
                        messageQueue.notify();
                    }
                } catch (IOException e) {
                    throw new RuntimeException(
                            "Exception in UDPTransport message receiver thread. "
                            + "Thread stopped!", e);
                } catch (TreplicaSerializationException e) {
                    /* Corrupted message: discard. */
                }
            }
        }

    }

    /**
     * This method is a dirty hack to discover the default multicast interface
     * of this host. It is necessary for multihomed machines to make sure our
     * local id is the same as the sending address of our multicast messages.
     * <p>
     * 
     * @return the process ID that will appear in sent multicast messages.
     */
    private UDPProcessId discoverTransportId()
            throws IOException, UnknownHostException {
        int port = mPort;
        while (port == mPort) {
            port = new Random().nextInt(28000) + 2000;
        }
        MulticastSocket dummy = new MulticastSocket(port);
        dummy.joinGroup(InetAddress.getByName(mIP));
        Thread t = new Thread(new UDPSpammer(uSocket, 
                InetAddress.getByName(mIP), port));
        t.start();
        byte[] dummyBuffer = new byte[16];
        DatagramPacket dummyPacket =
            new DatagramPacket(dummyBuffer, dummyBuffer.length);
        dummy.receive(dummyPacket);
        while (!isLocalAddress(dummyPacket.getAddress())) {
            dummy.receive(dummyPacket);
        }
        t.interrupt();
        return new UDPProcessId(dummyPacket.getAddress().getAddress(),
                                dummyPacket.getPort());
    }

    /**
     * Checks if an internet protocol address belongs to some interface in
     * this host. <p>
     *  
     * @param address the address to check.
     * @return <code>true</code> if this address is local;
     *         <code>false</code> otherwise.
     */
    private boolean isLocalAddress(InetAddress address) throws SocketException {
        Enumeration interfaces = NetworkInterface.getNetworkInterfaces();
        while (interfaces.hasMoreElements()) {
            NetworkInterface i = (NetworkInterface) interfaces.nextElement();
            Enumeration addresses = i.getInetAddresses();
            while (addresses.hasMoreElements()) {
                InetAddress a = (InetAddress) addresses.nextElement();
                if (address.equals(a)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * This class sends UDP messages to a determined IP and port, through a
     * provided socket until it is interrupted. <p>
     */
    private class UDPSpammer implements Runnable {

        private DatagramSocket socket;
        private InetAddress destination;
        private int port;

        protected UDPSpammer(DatagramSocket socket, InetAddress destination,
                             int port) {
            this.socket = socket;
            this.destination = destination;
            this.port = port;
        }

        public void run() {
            byte[] buffer = new byte[1];
            DatagramPacket packet = 
                new DatagramPacket(buffer, buffer.length, destination, port);
            while (true) {
                try {
                    socket.send(packet);
                    Thread.sleep(1000);
                } catch (IOException e) {
                } catch (InterruptedException e) {
                    return;
                }
            }
        }
    }

}
