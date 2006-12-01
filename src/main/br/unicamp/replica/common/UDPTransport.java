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

package br.unicamp.replica.common;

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

import br.unicamp.replica.ProcessId;
import br.unicamp.replica.ReplicaIOException;
import br.unicamp.replica.ReplicaSerializationException;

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
    
    private String multicastIP;
    private int multicastPort;
    private ByteArrayOutputStream _outBuffer;
    private DatagramSocket _uSocket;
    private MulticastSocket _mSocket;
    private UDPProcessId _id;
    protected LinkedList _messageQueue;

    
    /**
     * Creates a new UDP transport with a default multicast IP and port. <p>
     * 
     * @throws ReplicaIOException if an I/O error occurs.
     */
    public UDPTransport() throws ReplicaIOException {
        this(DEFAULT_MULT_IP, DEFAULT_MULT_PORT);
    }

    /**
     * Creates a new UDP transport with provided multicast IP and port. <p>
     * 
     * @param address the multicast ip address.
     * @param port the multicast port.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    public UDPTransport(String address, int port) throws ReplicaIOException {
        try {
            multicastIP = address;
            multicastPort = port;
            _outBuffer = new ByteArrayOutputStream();
            _uSocket = new DatagramSocket();
            _mSocket = new MulticastSocket(multicastPort);
            _mSocket.joinGroup(InetAddress.getByName(multicastIP));
            _id = discoverTransportId();
            _messageQueue = new LinkedList();
            Thread t = new Thread(new Receiver(_uSocket, _id));
            t.setDaemon(true);
            t.start();
            t = new Thread(new Receiver(_mSocket, null));
            t.setDaemon(true);
            t.start();
        } catch (IOException e) {
            throw new ReplicaIOException(e);
        }
    }

    /**
     * @see Transport#getId()
     */
    public ProcessId getId() {
        return _id;
    }
    
    /**
     * @see Transport#receiveMessage()
     */
    public Message receiveMessage() {
        return receiveMessage(0);
    }
    
    /**
     * @see Transport#receiveMessage(int)
     */
    public Message receiveMessage(int timeout) {
        synchronized (_messageQueue) {
            if (_messageQueue.size() == 0) {
                try {
                    _messageQueue.wait(timeout);
                } catch (InterruptedException e) {
                }
            }
            if (_messageQueue.size() == 0) {
                return null; /* Timeout */
            }
            return (Message) _messageQueue.removeFirst();
        }
    }
    
    /**
     * @see Transport#sendMessage(Serializable)
     */
    public void sendMessage(Serializable message) 
            throws ReplicaIOException, ReplicaSerializationException {
        sendMessage(message, null);
    }
    
    /**
     * @see Transport#sendMessage(Serializable, ProcessId)
     */
    public void sendMessage(Serializable message, ProcessId destination)
            throws ReplicaIOException, ReplicaSerializationException {
        try {
            byte[] buffer = marshall(message); 
            DatagramPacket packet;
            if (destination == null) {
                packet = new DatagramPacket(buffer, buffer.length,
                        InetAddress.getByName(multicastIP), multicastPort);
            } else {
                UDPProcessId id = (UDPProcessId) destination;
                packet = new DatagramPacket(buffer, buffer.length,
                        id.getAddress(), id.getPort());
            }
            _uSocket.send(packet);
        } catch (IOException e) {
            throw new ReplicaIOException(e);
        }
    }
    
    /**
     * Marshalls a serializable object into a byte array. <p>
     * 
     * @param o the object to the marshalled.
     * @return a newly allocated byte array contaning the marshalled object. 
     * @throws ReplicaSerializationException if a serialization error occurs.
     */
    protected byte[] marshall(Serializable o) throws ReplicaSerializationException {
        synchronized (_outBuffer) {
            _outBuffer.reset();
            try {
                ObjectOutputStream out = new ObjectOutputStream(_outBuffer);
                out.writeObject(o);
            } catch (IOException e) {
                throw new ReplicaSerializationException(e);
            }
            return _outBuffer.toByteArray();
        }
    }
    
    /**
     * Unmarshalls a serializable object from a byte array. <p>
     * 
     * @param buffer the byte array.
     * @param length the number of bytes in the array to be unmarshalled.
     * @return the unmarshalled object. 
     * @throws ReplicaSerializationException if a serialization error occurs.
     */
    protected Serializable unmarshall(byte[] buffer, int length)
            throws ReplicaSerializationException {
        try {
            ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(buffer, 0, length));
            return (Serializable) in.readObject();
        } catch (ClassNotFoundException e) {
            throw new ReplicaSerializationException(e);
        } catch (IOException e) {
            throw new ReplicaSerializationException(e);
        }
    }
    
    /**
     * This class implements a message receiver for a UDP socket. It listens
     * to messages, receives them, unmarshalls the payload, and put then
     * in the receive queue. <p>
     */
    private class Receiver implements Runnable {

        private DatagramSocket _socket;
        private UDPProcessId _receiver;

        protected Receiver(DatagramSocket socket, UDPProcessId receiver) {
            _socket = socket;
            _receiver = receiver;
        }

        public void run() {
            byte[] receiveBuffer = new byte[MAX_UDP_SIZE];
            DatagramPacket receivePacket =
                new DatagramPacket(receiveBuffer, receiveBuffer.length);
            while (true) {
                try {
                    _socket.receive(receivePacket);
                    UDPMessage message = 
                        new UDPMessage(unmarshall(receivePacket.getData(), 
                                                  receivePacket.getLength()),
                                       new UDPProcessId(receivePacket.getAddress(),
                                                        receivePacket.getPort()),
                                       _receiver);
                    synchronized (_messageQueue) {
                        _messageQueue.addLast(message);
                        _messageQueue.notify();
                    }
                } catch (IOException e) {
                    throw new RuntimeException(
                            "Exception in message receiver thread. "
                            + "Thread stopped!", e);
                } catch (ReplicaSerializationException e) {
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
        int port = multicastPort;
        while (port == multicastPort) {
            port = new Random().nextInt(28000) + 2000;
        }
        MulticastSocket dummy = new MulticastSocket(port);
        dummy.joinGroup(InetAddress.getByName(multicastIP));
        Thread t = new Thread(new UDPSpammer(_uSocket, 
                InetAddress.getByName(multicastIP), port));
        t.start();
        byte[] dummyBuffer = new byte[16];
        DatagramPacket dummyPacket =
            new DatagramPacket(dummyBuffer, dummyBuffer.length);
        dummy.receive(dummyPacket);
        while (!isLocalAddress(dummyPacket.getAddress())) {
            dummy.receive(dummyPacket);
        }
        t.interrupt();
        return new UDPProcessId(dummyPacket.getAddress(), dummyPacket.getPort());
    }

    /**
     * Checks if an internet protocol address belongs to some interface in
     * this host. <p>
     *  
     * @param address the address to check.
     * @return <code>true</code> if this adress is local;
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

        private DatagramSocket _socket;
        private InetAddress _destination;
        private int _port;

        protected UDPSpammer(DatagramSocket socket, InetAddress destination,
                             int port) {
            _socket = socket;
            _destination = destination;
            _port = port;
        }

        public void run() {
            byte[] buffer = new byte[1];
            DatagramPacket packet = 
                new DatagramPacket(buffer, buffer.length, _destination, _port);
            while (true) {
                try {
                    _socket.send(packet);
                    Thread.sleep(1000);
                } catch (IOException e) {
                } catch (InterruptedException e) {
                    return;
                }
            }
        }
    }

}
