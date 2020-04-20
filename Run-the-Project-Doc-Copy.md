# Run the Project

To see the project in action, follow the steps below. As part of the *Setup*, the required code has already been deployed to your vault.

This project involves creating a document in the source vault that then creates a document in the target vault, using the document transfer SDK support.

## Source Vault

1. In the Source Vault select the **Create button** -> **Document** -> **Upload**

![Screen_Shot_2020-03-31_at_3.42.27_PM](https://user-images.githubusercontent.com/50919160/79590741-689e1e80-80cf-11ea-8175-1f7043346ba3.png)

![Screen_Shot_2020-03-31_at_3.43.23_PM](https://user-images.githubusercontent.com/50919160/79590742-689e1e80-80cf-11ea-9842-ed83e7d8d100.png)

![Screen_Shot_2020-03-31_at_3.44.30_PM](https://user-images.githubusercontent.com/50919160/79590743-6936b500-80cf-11ea-8d66-11a5a6c74cad.png)

2. Drag in any document you wish to copy or use the sample file **Example_vSDK_Document.txt** in the **deploy-vpk/source-vault directory**.
3. Select the **Document Type** of **vSDK Spark Copy Document**
4. Click the **Save** button
5. **Check Out** the document and then **Check In** a new version to create a v0.2 of the document

![checkout](https://user-images.githubusercontent.com/50919160/79590735-66d45b00-80cf-11ea-8ff3-7cffc9dcbbc4.png)

![checkin](https://user-images.githubusercontent.com/50919160/79590736-676cf180-80cf-11ea-8a93-40e52d3c3d51.png)

6. Add a document attachment by dragging in an attachment (Optional)

![Add_Attachment_Before](https://user-images.githubusercontent.com/50919160/79590738-68058800-80cf-11ea-90cb-0f12ff6b792e.png) ![Add_Attachment_After](https://user-images.githubusercontent.com/50919160/79591078-efeb9200-80cf-11ea-9a3e-29a92f9d85c9.png)

7. In the **User Actions** dropdown click the **Approve Document** option and when prompted click **Yes**

![Screen_Shot_2020-03-31_at_3.46.01_PM](https://user-images.githubusercontent.com/50919160/79590731-663bc480-80cf-11ea-98e1-3ab98437ea95.png)


The document will then be sent to the target Vault.

## Target Vault

1. In the Target Vault select **Library** in the top navigation
2. Verify that the document was transferred and that the version is v1.0

![Target_Library_All_Documents](https://user-images.githubusercontent.com/50919160/79590737-676cf180-80cf-11ea-9307-4473f4c224de.png)

3. Click on the document and in the information panel check the versions, rendition and attachments have also been transferred

![Copied_Doc_Info](https://user-images.githubusercontent.com/50919160/79590740-68058800-80cf-11ea-86a2-d43338482956.png)

That completes the sample project. Please refer to the wiki pages and code for more details about the project.