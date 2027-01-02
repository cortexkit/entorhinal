always_approve_for_workspace = Always allow new projects in this workspace
approve_once = Allow once
approve_outside_publishers_here = If you allow it, this computer also trusts the outside publishers named here, for this installation only.
approve_project_folder_here = All Fonsos on this computer may then use the project's folder.
catalog_kind = { $kind ->
    [ability] Abilities
    [flow] Automations
    [memory_profile] Memory profiles
    [persona] Personas
    [plugin] Plugins
    [role] Roles
   *[skill] Skills
    }
catalog_module_kind = { $kind ->
    [ability] Abilities ({ $name })
    [flow] Automations ({ $name })
    [memory_profile] Memory profiles ({ $name })
    [persona] Personas ({ $name })
    [plugin] Plugins ({ $name })
    [role] Roles ({ $name })
   *[skill] Skills ({ $name })
    }
create_workspace_prompt = { $caller } wants to create the workspace "{ $target }".
create_workspace_title = { $caller }: create workspace { $target }
deny = Don't allow
github_skill_commit = Commit: { $commit }
github_skill_hash = SHA-256: { $hash }
github_skill_label = GitHub skill (Fonsos and Projects)
github_skill_not_checked = From GitHub. CortexKit doesn't check it and can't take it back.
install_has_unapproved_publisher = It includes packages from an outside publisher that you haven't approved yet.
install_packages_prompt = { $caller } wants to install { $target }.
install_packages_title = { $caller }: install { $target }
outside_publisher = Outside publisher
project_kind = Kind of project
register_project_prompt = { $caller } wants to add the project "{ $target }".
register_project_title = { $caller }: add project { $target }
trust_publisher_for_install = Install and trust this publisher once
