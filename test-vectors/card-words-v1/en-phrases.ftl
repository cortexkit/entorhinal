always_approve_for_workspace = Approve always for this workspace
approve_once = Approve once
approve_outside_publishers_here = Approve the disclosed outside publishers on this computer.
approve_project_folder_here = The folder will be approved for Fonsos on this computer.
catalog_kind = { $kind ->
    [ability] Abilities
    [flow] Flows
    [memory_profile] Memory profiles
    [persona] Personas
    [plugin] Plugins
    [role] Roles
   *[skill] Skills
    }
catalog_module_kind = { $kind ->
    [ability] Abilities ({ $name })
    [flow] Flows ({ $name })
    [memory_profile] Memory profiles ({ $name })
    [persona] Personas ({ $name })
    [plugin] Plugins ({ $name })
    [role] Roles ({ $name })
   *[skill] Skills ({ $name })
    }
create_workspace_prompt = { $caller } requests permission to create workspace { $target }.
create_workspace_title = { $caller }: create workspace { $target }
deny = Deny
github_skill_commit = Commit: { $commit }
github_skill_hash = SHA-256: { $hash }
github_skill_label = GitHub skill (Fonsos and Projects)
github_skill_not_checked = From GitHub. CortexKit doesn't check or revoke it.
install_has_unapproved_publisher = This install includes packages from an outside publisher without a covering grant.
install_packages_prompt = { $caller } requests permission to install catalog packages { $target }.
install_packages_title = { $caller }: install catalog packages { $target }
memory_domain = Memory domain
register_project_prompt = { $caller } requests permission to register project { $target }.
register_project_title = { $caller }: register project { $target }
trust_publisher_for_install = Trust this publisher for this install
