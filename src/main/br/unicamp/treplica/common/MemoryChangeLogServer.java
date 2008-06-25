package br.unicamp.treplica.common;import java.io.EOFException;
import java.io.File;
import java.io.FileDescriptor;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;
import java.util.Map.Entry;

import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;



import br.unicamp.treplica.common.ServerAction;

public class MemoryChangeLogServer implements ChangeLog {

    private static final String CHANGE_SUFFIX = "changes";
    private static final String CHECKPOINT_SUFFIX = "checkpoint";
    
    private long nextCheckpoint;
    private long nextChangeBlock;
    
    
    private FileDescriptor changesFileDescriptor;
    private ObjectOutputStream changesStream;
    
    public MemoryChangeLogServer(String directory, ChangeLogClient client)
            throws TreplicaIOException, TreplicaSerializationException {
 
    }

    private String generateChangeBlockName(long checkpoint, long changes) {
    }

    private String generateCheckpointName(long checkpoint) {

    }

    private void loadLastCheckpoint(ChangeLogClient client)
            throws TreplicaIOException, TreplicaSerializationException {
    }

    private void loadChangeBlocks(ChangeLogClient client) {
 
    }

    public void writeChange(Serializable change) throws TreplicaIOException {

    }
    
    public void writeCheckpoint(Serializable checkpoint) throws TreplicaIOException {

    }

	
}
