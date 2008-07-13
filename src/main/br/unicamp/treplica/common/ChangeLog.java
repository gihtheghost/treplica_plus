package br.unicamp.treplica.common;

import java.io.File;
import java.io.Serializable;

import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;

public interface ChangeLog {
        
    public abstract void writeChange(Serializable change) throws TreplicaIOException;
    
    public abstract void writeCheckpoint(Serializable checkpoint) throws TreplicaIOException;
    
    public abstract void openChangeLog(String stableMedia, ChangeLogClient client) throws TreplicaIOException, TreplicaSerializationException;

}