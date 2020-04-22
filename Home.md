Vault Spark is a message queue system that allows developers to use the Vault Java SDK to send and receive messages from a durable queue. It can be used to allow for loosely coupled, asynchronous integration within a vault, between different vaults, or between vault and an external system. This example use case focuses on using Spark to initiate the copying of documents from a source vault to a target vault and describes an example use cases along with sample code that you can use with your vault to step through the code in the Vault Java SDK Debugger.

## **Introduction**

The **vsdk-spark-doc-copy-sample** project covers the use of Spark Messaging to propagate messages from one vault (source) to another vault (target) to notify it a document needs copying. Details of individual documents to be copied are held in the *integration transactions* record of the source vault, which are processed within the target Vault using various document copy methods. The project will step through:

* Setup of the necessary Vault to Vault components
    * Vault _Connection_ records
    * Vault _Queues_ for the inbound and outbound Spark Messages
    * Vault Connection _Integrations_ to organize an integration business process
    * Vault Integration _Integration Points_ to organize full round-trip step in an integration
    * Various Vault components for the sample project
* Sample Code for:
    * Marking a record for copy and notifying the target vault - when a document's lifecycle state changes to _approved_, a pending entry is placed in the _integration transactions_ record of the source vault and a Spark message is sent to the target vault to notify it the changes has occurred. 
    * Retrieving and copying the documents into the target vault - when the spark message is received it initiates a message processor in the target vault, which uses HTTP callouts to retrieve details of the pending _integration transaction_ and the subsequent source documents to be copied. The copy of the document is then created in the target vault, and the *integration transactions* record is updated so the record isn't reprocessed.

**You will need two sandbox vaults to run through this project.**

### Business Use Case

#### Connected Data

A user needs to copy a document from a source vault to a document in another target vault, including some of the documents metadata, all document versions, the document rendition from the source vault and any document attachments. The document copy process should be started automatically when the document lifecycle state changes to **Approved** using a state change action.

## **Setup**

There are five main steps to setup this project for use.
1.  Create and configure _Connection_ records in the source and target vaults that link them together.
1.  Import the _Vault Packages (VPKs)_ to create necessary components. 
1.  Create and configure the Spark Message _Queues_.
1.  Create and configure Integrations.
1.  Create and configure Integration Points.

The project contains separate vault packages (VPK) in the "deploy-vpk" directory with the necessary Objects, Vault Java SDK code and Document. One is for your *source* vault - the vault where you want to copy documents from - and the second one is for your *target* vault - the vault where you want the documents to be copied to.

### **Create Connections**

The *Connection* object is used to create records that define connections between different vaults or between a vault and an external system.

In this use case, we will create Vault to Vault records to link a *source* vault to a *target* vault.

#### First, in the source vault

1.  Log in and navigate to **Admin** > **Connections** tab > **Connections** and click **Create**
1.  Choose the **Vault to Vault** connection type. Select **Continue**.
1.  Enter **Doc Copy Connection** in the **Name** field. 
1.  Enter **vsdk_doc_copy_connection** in the **API Name** field. 
1.  Select your vault owner as the **Authorized Connection User**.
1.  Select **Save**.

    <img src="https://user-images.githubusercontent.com/50919160/79589832-f24cec80-80cd-11ea-90c2-44f001e29f0f.png"  label="workflowstep1" width="90%"/>

    *  This connection file is uploaded into the target vault to authorize a connection back to the source vault.

    <img src="https://user-images.githubusercontent.com/50919160/79589837-f2e58300-80cd-11ea-8c5b-d4cb29172111.png"  label="Download Connection File"/>

#### Next, in the target vault

1.  Log in and navigate to **Admin** > **Connections** tab > **Connections** and click **Create**
1.  Choose the **Vault to Vault** connection type. Select **Continue**.
1.  Enter **Doc Copy Connection** in the **Name** field. 
1.  Enter **vsdk_doc_copy_connection** in the **API Name** field. 
1.  Select your vault owner as the **Authorized Connection User**.
1.  Click **Save**.
1. From the **Actions** menu of the new connection record, select **Connect from File**
1. At the prompt, select **Choose** and locate the connection file you downloaded from your source vault.
1. Click **Continue**.

#### Last, Approve the Connections

To Activate the Connection between your two Vaults you must Approve the Connection on both Vaults.

1. Log into your Source Vault
1. Navigate to **Admin** > **Connections**
1. Click on your newly created Connection (It should be called _Doc Copy Connection_
1. At the top in green is a prompt (see screen shot), click on the **Complete** button
1. In popup select the **Approve Connection** radio button, and click the **Complete** button
1. Repeat steps 1 through 5 on your Target Vault

<img src="https://user-images.githubusercontent.com/50919160/79589835-f2e58300-80cd-11ea-9965-f2fc20aeab98.png"  label="Approve Connection" />

<img src="https://user-images.githubusercontent.com/50919160/79589831-f24cec80-80cd-11ea-8e85-3e398df62c6b.png"  label="Approve Connection"/>

After a successful upload of the connection file, the connections in both vaults should have a Lifecycle State of "Active" and the "Remote Vault Details" section should be populated.

The connection between vaults is now validated and ready for use!

### **Import Vault Packages**

The VPKs need to be deployed to your vault prior to debugging these use cases. 

#### First, you need to download the project

1. Clone or download the sample Maven project [vSDK Spark Doc Copy Sample](https://github.com/veeva/vsdk-spark-copy-doc-sample) from GitHub.
1. Run through the [Getting Started](https://developer.veevavault.com/sdk/#Getting_Started) guide to set up your deployment environment.

#### **Source vault** - deploy the required components

1. Navigate to **Admin** > **Settings**
2. Click the **Edit** button in the upper right
3. In the **Configuration Management section**, ensure that the **Allow Inbound Packages** checkbox is checked
4. Then navigate to **Admin** > **Deployment** > **Inbound Packages** and click **Import**.
5. Select the following file:  

    > **Object and code** components:  `<PROJECT_DIRECTORY>\deploy-vpk\source-vault\vsdk-spark-doc-copy-source-obj-components.vpk`.

6. From the **Actions** menu, select **Review & Deploy**. Vault displays a list of all code components in the package.  
7. Review the prompts, then click **Next** and **Finish** to deploy the package. You will receive an email when the deployment is complete.
8. Repeat steps 4-7 for the following vault **document** component VPK:  

    > **Document** components:  `<PROJECT_DIRECTORY>\deploy-vpk\source-vault\vsdk-spark-doc-copy-source-doc-components.vpk`.

Once the packages have been deployed, you will want to review the configuration and understand the normal behavior so you can observe the effects of the sample code. Any warnings in the deployment logs or a status of **Blocked** can be ignored.

#### **Target Vault** - deploy the required code and components

1. Navigate to **Admin** > **Settings**
2. Click the **Edit** button in the upper right
3. In the **Configuration Management section**, ensure that the **Allow Inbound Packages** checkbox is checked
4. Navigate to **Admin** > **Deployment** > **Inbound Packages** and click **Import**.
5. Select the following file: 

    > **Object and code** components:  `<PROJECT_DIRECTORY>\deploy-vpk\target-vault\vsdk-spark-doc-copy-target-obj-components.vpk`.

6.  From the **Actions** menu, select **Review & Deploy**. Vault displays a list of all components in the package.  
7.  Review the prompts, then click **Next** and **Finish** to deploy the package. You will receive an email when the deployment is complete.
8.  Repeat steps 4-7 for the following vault **document** component VPK:  

    > **Document** components:  `<PROJECT_DIRECTORY>\deploy-vpk\target-vault\vsdk-spark-doc-copy-target-doc-components.vpk`.

Once the packages have been deployed, you will want to review the configuration and understand the normal behavior so you can observe the effects of the sample code. Any warnings in the deployment logs can be ignored.

Below is a rundown of the included components.

##### Objects
Source Vault:
- **Integration Transaction** (integration_transaction__c)

##### Document Types
Source Vault:
- **vSDK Spark Copy Document** (vsdk_spark_copy_document__c)

Target Vault:
- **vSDK Spark Copy Document** (vsdk_spark_copy_document__c)

##### Document Lifecycles
Source Vault:
- **vSDK Spark Copy Doc Lifecycle** (vsdk_spark_copy_doc_lifecycle__c)

Target Vault:
- **vSDK Spark Copy Doc Lifecycle** (vsdk_spark_copy_doc_lifecycle__c)

##### Picklists
Source Vault:
- **Transaction Status** (transaction_status__c)

##### Page Layouts
Source Vault:
- **Integration Transaction Detail Page Layout** (integration_transaction_detail_page_layo__c)

##### Code
Source Vault:
- Record Action: com.veeva.vault.custom.actions.vSdkDocCopyDocumentAction.java

Target Vault:
- Message Processor:  com.veeva.vault.custom.processors.vSDKDocCopyMessageProcessor.java
- User Defined Class: com.veeva.vault.custom.udc.vSDKDocCopy
- User Defined Class: com.veeva.vault.custom.udc.vSDKSparkHelper

### **Create Queues**
A **Queue** on each of the target and source vaults needs to be configured to utilize the Spark messaging functionality. These queues will handle messages that are produced via the Vault Java SDK `Message` and `QueueService`.

![Queue_Config](https://user-images.githubusercontent.com/50919160/79589828-f11bbf80-80cd-11ea-86de-20c1008b3218.png)

#### Target Vault Queue

1.  The target vault queue needs to be configured first.
2.  In the **target** vault, log in and navigate to **Admin** > **Configuration** > **Queue Setup** > **Queues** and click **Create**.
3.  Set the following values:
    *  **Label**: vSDK Doc Copy In Queue
    *  **Name**: vsdk_doc_copy_in_queue
    *  **Queue Type**: Inbound
    *  **Message Processor**: com.veeva.vault.custom.processors.vSDKDocCopyMessageProcessor
    *  **Message Processor User**: &lt;Vault Owner&gt;
4. Click **Save**
5. On the new Queue, scroll down to the **Queue Connections** section and click **Create**.
6. Select the **vsdk_doc_copy_connection** and click **Save**.

#### Source Vault Queue

1.  The source vault queue needs to be configured second.
2.  In the **source** vault, log in and navigate to **Admin** > **Configuration** > **Queue Setup** > **Queues** and click **Create**.
3.  Set the following values:
    *  **Label**: vSDK Doc Copy Out Queue
    *  **Name**: vsdk_doc_copy_out_queue
    *  **Queue Type**: Outbound
4. Click **Save**
5. On the new Queue, scroll down to the **Queue Connections** section and click **Create**.
6. Select the **vsdk_doc_copy_connection**.
7. For **Deliver to Queue**, select the **vsdk_doc_copy_in_queue**.
8.  Click **Save**.

### **Create Integration**

Integrations are a way to organize the business process supported by the Spark integration.  It gives non-coders insight into the configuration and goals of an integrations. It is recommended to use descriptive naming that indicates to a non-technical viewer what an integration is used for.

#### **Source Vault** - Create the 'Document Copies' integration

1. Navigate to **Admin** > **Connections**
2. Select the **Connection** you created earlier called 'Doc Copy Connection'
3. Expand the **Integrations section** and click the **Create** button.
4. Set the following values
   * **Name**: Doc Copies
   * **Integration API Name**: document_copies__c
   * **Status**: Active
5. Click **Save**

![Source_-_Create_Integration](https://user-images.githubusercontent.com/50919160/79589833-f24cec80-80cd-11ea-9d8b-6b8bcdb6e871.png)

#### **Target Vault** - Create the 'Document Copies' integration

1. Navigate to **Admin** > **Connections**
2. Select the **Connection** you created earlier called 'Doc Copy Connection'
3. Expand the **Integrations section** and click the **Create** button.
4. Set the following values
   * **Name**: Document Copies
   * **Integration API Name**: document_copies__c
   * **Status**: Active
5. Click **Save**

### **Create Integration Points**

Integration points are a way to organize a complete round trip of data flows.  There are multiple Integration Points for each Integration.  This gives a non-coder user insight into some of the details of an Integration.

#### **Source Vault** - Create the outbound Integration Point

1. Navigate to **Admin** > **Connections**
2. Select the **Connection** you created earlier called 'Doc Copy Connection'
3. Expand the **Integration section** and click on the 'Doc Copies' **Integration** you just created
4. Expand the **Integration Points - Inbound** and **Integration Point - Outbound** sections
   * **Note**: There is no Inbound Integration Point configured on the Source system.  In this demo data only flows outbound from the source system with no inbound messages.  One way integration.
5. Click the **Create** button in the **Integration Points - Outbound** section.
6. Set the following values
   * **Name**: Send Doc Copies
   * **Integration Point API Name**: send_document_copy__c
   * **Description**: Send document for copy
   * **Status**: Active
7. Click **Save**

<img src="https://user-images.githubusercontent.com/50919160/79589839-f37e1980-80cd-11ea-8ae3-0e9ba6c114d5.png"  label="Create_Source_Integration" width="90%"/>

#### **Target Vault**

For the Target Vault we will setup Inbound Connections to support the movement of documents from the Source Vault.

##### Configure Inbound

1. Navigate to **Admin** > **Connections**
2. Select the **Connection** you created earlier on the source system called 'Doc Copy Connection'.
3. Expand the **Integration section** and click on the 'Document Copies' **Integration** you just created
4. Expand the **Integration Points - Inbound** and **Integration Point - Outbound** sections.
5. Click the **Create** button in the **Integration Points - Inbound** section.
6. Set the following values
   * **Name**: Receive Doc Copies
   * **Integration Point API Name**: receive_document_copy__c
   * **Description**: Receive document to copy
   * **Status**: Active
7. Click **Save**

## **Next Steps**

### Data Sync

- [Run the project](./Run-the-Project-Doc-Copy) provides details of how to run the project.
- [Code logic](./Document-Transfer-Source-Messages) provides a detailed understanding of how the sample components work for document copy.
