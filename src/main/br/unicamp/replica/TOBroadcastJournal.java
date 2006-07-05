/*
 * Copyright (C) 2006 Gustavo Maciel Dias Vieira
 * This file is distributed with the same license of prevayler.
 */

package prevaylerexperiments;

import java.io.Serializable;

import org.jgroups.Channel;
import org.jgroups.ChannelException;
import org.jgroups.JChannel;
import org.jgroups.Message;
import org.jgroups.TimeoutException;

import wheelexperiments.reactive.Journal;

public class TOBroadcastJournal implements Journal {

    protected Channel _channel;
    protected Receiver _receiver;
    
    public TOBroadcastJournal(String group) {
        try {
            String configuration =
                "UDP(mcast_addr=228.1.2.3;mcast_port=45566;ip_ttl=32;bind_addr=10.23.23.1):" +
                "PING(timeout=3000;num_initial_members=6):" +
                "FD(timeout=3000):" +
                "VERIFY_SUSPECT(timeout=1500):" +
                "pbcast.NAKACK(gc_lag=10;retransmit_timeout=600,1200,2400,4800):" +
                "UNICAST(timeout=600,1200,2400,4800):" +
                "pbcast.STABLE(desired_avg_gossip=10000):"+
                "FRAG:" +
                "pbcast.GMS(join_timeout=5000;join_retry_timeout=2000;" +
                           "shun=true;print_local_addr=true)";
            _channel = new JChannel(configuration);
            _channel.connect(group);
            new Thread(new MessageListener()).start();
        } catch (ChannelException e) {
            throw new RuntimeException(e);
        }
    }
    
    public void addReceiver(Receiver receiver) {
        _receiver = receiver;
        
        //---------- A suggestion. ---------------------
        //_receiver.init(someInitialBusinessSystem())
        //
        //for (someTransaction = allRemainingTransactions()) {
        //    _receiver.elementAdded(someTransaction);
        //}
    }

    public void add(Object object) {
        try {
            _channel.send(null, null, (Serializable) object);
            // Message sends are asynchronous, but journal additions are
            // synchronous. This thread should sleep now to be woke up
            // when the receiver was (synchronously) notified of the
            // addition.
        } catch (ChannelException e) {
            throw new RuntimeException(e);
        }
    }

    private class MessageListener implements Runnable {
        public void run () {
            while (true) {
                Object message;
                try {
                    message = _channel.receive(0);
                    if (message instanceof Message) {
                        try {
                            _receiver.elementAdded(((Message) message).getObject());
                        } catch (Throwable t) {
                            // Exception in transaction.
                            t.printStackTrace();
                        }
                    } // else..
                    // There are a whole lot of different messages types. One
                    // of then brings the new state (:0), other asks for the
                    // state, yet another informs of membership changes. Right
                    // now I'm not sure of how to handle this, it depends on
                    // the snapshots...
                } catch (ChannelException e) {
                    throw new RuntimeException(e);
                } catch (TimeoutException e) {
                    throw new RuntimeException(e);
                }
            }
        }
    }
}
