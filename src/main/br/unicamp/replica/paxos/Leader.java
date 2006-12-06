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

import br.unicamp.replica.ProcessId;
import br.unicamp.replica.ReplicaException;
import br.unicamp.replica.common.Message;
import br.unicamp.replica.common.Transport;
import br.unicamp.replica.common.UDPTransport;


/**
 * This class... <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Leader {
    
    protected Transport transport;
    protected int timeout;
    protected ProcessId leader;
    protected long leaderTimestamp;

    public Leader(Transport transport, int timeout) {
        this.transport = transport;
        this.timeout = timeout;
        leader = transport.getId();
        System.out.println("I'm the leader!");
        Thread tick = new Thread(new Tick());
        tick.setDaemon(true);
        tick.start();
    }
    
    public ProcessId getLeader() {
        return leader;
    }
    
    public Message receiveMessage() throws ReplicaException {
        Message message = transport.receiveMessage();
        ProcessId sender = message.getSender();
        if (sender.compareTo(leader) > 0) {
            System.out.println("Leader is " + sender);
            leader = sender;
        }
        if (sender.equals(leader)) {
            leaderTimestamp = System.currentTimeMillis();
        }
        return message;
    }

    private class Tick implements Runnable {

        public void run() {
            while (true) {
                if (leader.equals(transport.getId())) {
                    try {
                        transport.sendMessage(leader);
                    } catch (ReplicaException e) {
                        // TODO Auto-generated catch block
                        e.printStackTrace();
                    }
                } else if (leaderTimestamp < (System.currentTimeMillis() - 2*timeout)) {
                    System.out.println("I'm the leader!");
                    leader = transport.getId();
                }
                try {
                    Thread.sleep(timeout);
                } catch (InterruptedException e) {
                }
            }
        }
        
    }
    
    public static void main(String[] args) throws ReplicaException {
        
        Leader l = new Leader(new UDPTransport(), 1000);
        while (true) {
            l.receiveMessage();
        }
        
    }
    
}
